package mempool

import (
	"bytes"

	"math/bits"
	"sort"
	"sync"

	"bitcoin-pure/internal/consensus"
	"bitcoin-pure/internal/types"
	"bitcoin-pure/internal/utreexo"
)

var selectionScratchPool = sync.Pool{
	New: func() any {
		return &selectionScratch{
			included:          make(map[[32]byte]struct{}),
			claimed:           make(map[types.OutPoint]struct{}),
			seenPackageClaims: make(map[types.OutPoint]struct{}),
		}
	},
}

type packageCandidate struct {
	TxID    [32]byte
	Entries []*Entry
	Fee     uint64
	Size    int
}

// Each transaction is frozen once per epoch. Packages share read-only
// references to common ancestors while selection runs outside the pool lock.
type selectionSnapshot struct {
	candidates  [][]*SnapshotEntry
	wakeByEntry map[[32]byte][]int
}

type selectionCache struct {
	frontier map[[32]byte]packageCandidate
	snapshot *selectionSnapshot
}

// selectionScratch reuses the transient working sets needed while walking the
// cached package frontier. The selection algorithm revisits many candidates per
// block build, so pooling these buffers removes a large amount of short-lived
// map and slice churn without changing ordering or policy behavior.
type selectionScratch struct {
	filtered              []SnapshotEntry
	queue                 []int
	queued                []bool
	completed             []bool
	included              map[[32]byte]struct{}
	claimed               map[types.OutPoint]struct{}
	seenPackageClaims     map[types.OutPoint]struct{}
	seenPackageClaimOrder []types.OutPoint
}

func borrowSelectionScratch() *selectionScratch {
	scratch := selectionScratchPool.Get().(*selectionScratch)
	clear(scratch.included)
	clear(scratch.claimed)
	scratch.filtered = scratch.filtered[:0]
	scratch.queue = scratch.queue[:0]
	scratch.seenPackageClaimOrder = scratch.seenPackageClaimOrder[:0]
	return scratch
}

func releaseSelectionScratch(scratch *selectionScratch) {
	if scratch == nil {
		return
	}
	scratch.resetSeenPackageClaims()
	clear(scratch.included)
	clear(scratch.claimed)
	scratch.filtered = scratch.filtered[:0]
	scratch.queue = scratch.queue[:0]
	selectionScratchPool.Put(scratch)
}

func (s *selectionScratch) prepareWakeState(candidateCount int) ([]bool, []bool, []int) {
	if cap(s.queued) < candidateCount {
		s.queued = make([]bool, candidateCount)
	} else {
		s.queued = s.queued[:candidateCount]
		clear(s.queued)
	}
	if cap(s.completed) < candidateCount {
		s.completed = make([]bool, candidateCount)
	} else {
		s.completed = s.completed[:candidateCount]
		clear(s.completed)
	}
	s.queue = s.queue[:0]
	return s.queued, s.completed, s.queue
}

func (s *selectionScratch) resetSeenPackageClaims() {
	for _, spent := range s.seenPackageClaimOrder {
		delete(s.seenPackageClaims, spent)
	}
	s.seenPackageClaimOrder = s.seenPackageClaimOrder[:0]
}

// SelectForBlock preserves the caller's committed UTXO map and keeps selection
// state inside an overlay, so read-only callers do not pay for a full clone.
func (p *Pool) SelectForBlock(chainUtxos consensus.UtxoSet, rules consensus.ConsensusRules, maxTxBytes int) ([]SnapshotEntry, uint64) {
	selected, totalFees, _ := p.SelectForBlockOverlay(chainUtxos, rules, maxTxBytes)
	return selected, totalFees
}

// SelectForBlockOverlay builds block candidates against an immutable base UTXO
// map and returns the post-selection overlay so callers can keep extending the
// tentative block state without materializing the full live set.
func (p *Pool) SelectForBlockOverlay(baseUtxos consensus.UtxoSet, rules consensus.ConsensusRules, maxTxBytes int) ([]SnapshotEntry, uint64, *consensus.UtxoOverlay) {
	p.mu.Lock()
	snapshot := p.selectionSnapshotLocked()
	p.mu.Unlock()
	return p.selectForBlock(baseUtxos, rules, maxTxBytes, snapshot)
}

// SelectForBlockOverlayWithLookupLimit builds a template from the committed
// chain lookup. A zero transaction limit leaves only the byte budget.
func (p *Pool) SelectForBlockOverlayWithLookupLimit(baseLookup consensus.UtxoLookup, context consensus.TxValidationContext, rules consensus.ConsensusRules, maxTxBytes int, maxTxs int) ([]SnapshotEntry, uint64, *consensus.UtxoOverlay) {
	p.mu.Lock()
	snapshot := p.selectionSnapshotLocked()
	p.mu.Unlock()
	overlay := consensus.NewUtxoOverlayWithLookup(consensus.LookupWithErrFromLookup(baseLookup))
	selected, fees := p.selectPackages(snapshot, baseLookup, overlay, context, rules, maxTxBytes, maxTxs, nil)
	return selected, fees, overlay
}

func (p *Pool) selectForBlock(base consensus.UtxoSet, rules consensus.ConsensusRules, maxTxBytes int, snapshot selectionSnapshot) ([]SnapshotEntry, uint64, *consensus.UtxoOverlay) {
	overlay := consensus.NewUtxoOverlay(base)
	selected, fees := p.selectPackages(snapshot, consensus.LookupFromSet(base), overlay, consensus.TxValidationContext{Params: consensus.MainnetParams()}, rules, maxTxBytes, 0, nil)
	return selected, fees, overlay
}

func (p *Pool) AppendForBlockOverlay(base consensus.UtxoSet, current *consensus.UtxoOverlay, rules consensus.ConsensusRules, maxTxBytes int, selected []SnapshotEntry) ([]SnapshotEntry, uint64) {
	p.mu.Lock()
	snapshot := p.selectionSnapshotLocked()
	p.mu.Unlock()
	return p.selectPackages(snapshot, consensus.LookupFromSet(base), current, consensus.TxValidationContext{Params: consensus.MainnetParams()}, rules, maxTxBytes, 0, selected)
}

// TryExtendTemplate leaves the overlay untouched when a new package could
// displace a cheaper one or when a selected transaction has left the pool.
func (p *Pool) TryExtendTemplate(base consensus.UtxoLookup, current *consensus.UtxoOverlay, context consensus.TxValidationContext, rules consensus.ConsensusRules, maxBytes int, selected []SnapshotEntry) ([]SnapshotEntry, uint64, bool) {
	snapshot, ok := p.extensionSnapshot(maxBytes, selected)
	if !ok || len(snapshot.candidates) == 0 {
		return nil, 0, ok
	}
	added, fees := p.selectPackages(snapshot, base, current, context, rules, maxBytes, 0, selected)
	return added, fees, true
}

func (p *Pool) extensionSnapshot(maxBytes int, selected []SnapshotEntry) (selectionSnapshot, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stats.bytes > maxBytes {
		return selectionSnapshot{}, false
	}
	for _, entry := range selected {
		if _, ok := p.entries[entry.TxID]; !ok {
			return selectionSnapshot{}, false
		}
	}
	if len(selected) == len(p.entries) {
		return selectionSnapshot{}, true
	}
	return p.selectionSnapshotLocked(), true
}

func (p *Pool) selectPackages(snapshot selectionSnapshot, preBlockLookup consensus.UtxoLookup, currentUtxos *consensus.UtxoOverlay, context consensus.TxValidationContext, rules consensus.ConsensusRules, maxTxBytes, maxTxs int, selected []SnapshotEntry) ([]SnapshotEntry, uint64) {
	scratch := borrowSelectionScratch()
	defer releaseSelectionScratch(scratch)
	appendOnly := make([]SnapshotEntry, 0, max(0, len(snapshot.candidates)-len(selected)))
	included := scratch.included
	claimed := scratch.claimed
	usedBytes := 0
	for _, entry := range selected {
		included[entry.TxID] = struct{}{}
		usedBytes += entry.Size
		for _, spent := range entry.SpentOutPoints {
			claimed[spent] = struct{}{}
		}
	}
	var totalFees uint64

	p.runSelectionSnapshot(snapshot, scratch, included, func(filtered []SnapshotEntry, filteredSize int, filteredFee uint64) bool {
		if maxTxs > 0 && len(selected)+len(appendOnly)+len(filtered) > maxTxs {
			return false
		}
		if maxTxBytes > 0 && usedBytes+filteredSize > maxTxBytes {
			return false
		}
		if !p.meetsRelayFloor(filteredFee, filteredSize) {
			return false
		}
		packageFees, ok := applyCandidatePackageSnapshot(preBlockLookup, currentUtxos, claimed, filtered, scratch, context, rules)
		if !ok {
			return false
		}
		usedBytes += filteredSize
		totalFees += packageFees
		for _, entry := range filtered {
			included[entry.TxID] = struct{}{}
			appendOnly = append(appendOnly, entry)
		}
		return true
	})

	sortSnapshotEntriesByTxID(appendOnly)
	return appendOnly, totalFees
}

func (p *Pool) AppendForBlock(preBlockUtxos consensus.UtxoSet, currentUtxos consensus.UtxoSet, rules consensus.ConsensusRules, maxTxBytes int, selected []SnapshotEntry) ([]SnapshotEntry, uint64) {
	overlay := consensus.NewUtxoOverlay(currentUtxos)
	appendOnly, totalFees := p.AppendForBlockOverlay(preBlockUtxos, overlay, rules, maxTxBytes, selected)
	overlay.ApplyToSet(currentUtxos)
	return appendOnly, totalFees
}

func (p *Pool) SelectionCandidateCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.selection != nil {
		return len(p.selection.frontier)
	}
	return len(p.entries)
}

func (p *Pool) cachedPackageCandidatesLocked() []packageCandidate {
	p.ensureSelectionLocked()
	ordered := make([]packageCandidate, 0, len(p.selection.frontier))
	for _, c := range p.selection.frontier {
		ordered = append(ordered, c)
	}
	sort.Slice(ordered, func(i, j int) bool { return candidateLess(ordered[i], ordered[j]) })
	return ordered
}

func (p *Pool) selectionSnapshotLocked() selectionSnapshot {
	if p.selection != nil && p.selection.snapshot != nil {
		return *p.selection.snapshot
	}
	live := p.cachedPackageCandidatesLocked()
	snapshot := selectionSnapshot{candidates: make([][]*SnapshotEntry, 0, len(live))}
	references := 0
	for _, candidate := range live {
		references += len(candidate.Entries)
	}
	var frozen map[*Entry]*SnapshotEntry
	// Each transaction heads one candidate. Extra references are ancestors.
	if references > len(live) {
		frozen = make(map[*Entry]*SnapshotEntry, len(live))
		snapshot.wakeByEntry = make(map[[32]byte][]int, len(live))
	}
	entries := make([]SnapshotEntry, 0, len(live))
	links := make([]*SnapshotEntry, 0, references)
	for i, candidate := range live {
		start := len(links)
		for _, entry := range candidate.Entries {
			view := frozen[entry]
			if view == nil {
				entries = append(entries, selectionSnapshotForEntry(entry))
				view = &entries[len(entries)-1]
				if frozen != nil {
					frozen[entry] = view
				}
			}
			links = append(links, view)
			if frozen != nil {
				snapshot.wakeByEntry[entry.TxID] = append(snapshot.wakeByEntry[entry.TxID], i)
			}
		}
		snapshot.candidates = append(snapshot.candidates, links[start:len(links):len(links)])
	}
	p.selection.snapshot = &snapshot
	return snapshot
}

func (p *Pool) packageForSelection(txid [32]byte) []*Entry {
	seen := make(map[[32]byte]struct{})
	ordered := make([]*Entry, 0)
	var visit func([32]byte)
	visit = func(current [32]byte) {
		if _, ok := seen[current]; ok {
			return
		}
		entry := p.entries[current]
		if entry == nil {
			return
		}
		seen[current] = struct{}{}
		parents := txidSetKeys(entry.Parents)
		sortTxIDs(parents)
		for _, parent := range parents {
			visit(parent)
		}
		ordered = append(ordered, entry)
	}
	visit(txid)
	return ordered
}

func (p *Pool) ensureSelectionLocked() {
	if p.selection != nil {
		return
	}
	p.rebuildSelectionLocked()
}

func (p *Pool) rebuildSelectionLocked() {
	frontier := make(map[[32]byte]packageCandidate, len(p.entries))
	for _, entry := range p.entries {
		candidate := p.candidateForTxLocked(entry.TxID)
		if len(candidate.Entries) == 0 {
			continue
		}
		frontier[candidate.TxID] = candidate
	}
	p.selection = &selectionCache{

		frontier: frontier,
	}
}

func (p *Pool) upsertSelectionCandidateLocked(txid [32]byte) {
	p.ensureSelectionLocked()
	p.selection.snapshot = nil
	candidate := p.candidateForTxLocked(txid)
	if len(candidate.Entries) == 0 {
		delete(p.selection.frontier, txid)
		return
	}
	p.selection.frontier[txid] = candidate
}

func (p *Pool) removeSelectionCandidatesLocked(remove map[[32]byte]struct{}) {
	if p.selection == nil || len(remove) == 0 {
		return
	}
	p.selection.snapshot = nil
	for txid := range remove {
		delete(p.selection.frontier, txid)
	}
}

func (p *Pool) candidateForTxLocked(txid [32]byte) packageCandidate {
	entries := p.packageForSelection(txid)
	candidate := packageCandidate{
		TxID:    txid,
		Entries: entries,
	}
	for _, entry := range entries {
		candidate.Fee += entry.Fee
		candidate.Size += entry.Size
	}
	return candidate
}

func filterCandidateEntriesInto(scratch *selectionScratch, candidate []*SnapshotEntry, included map[[32]byte]struct{}) ([]SnapshotEntry, int, uint64) {
	filtered := scratch.filtered[:0]
	size := 0
	var fee uint64
	for _, entry := range candidate {
		if _, ok := included[entry.TxID]; ok {
			continue
		}
		filtered = append(filtered, *entry)
		size += entry.Size
		fee += entry.Fee
	}
	scratch.filtered = filtered
	return filtered, size, fee
}

func applyCandidatePackageSnapshot(preBlockUtxos consensus.UtxoLookup, currentUtxos *consensus.UtxoOverlay, claimed map[types.OutPoint]struct{}, entries []SnapshotEntry, scratch *selectionScratch, context consensus.TxValidationContext, _ consensus.ConsensusRules) (uint64, bool) {
	defer scratch.resetSeenPackageClaims()
	createdInPackage := make(map[types.OutPoint]struct{})
	for _, entry := range entries {
		for _, spent := range entry.SpentOutPoints {
			if _, ok := claimed[spent]; ok {
				return 0, false
			}
			if _, ok := scratch.seenPackageClaims[spent]; ok {
				return 0, false
			}
			scratch.seenPackageClaims[spent] = struct{}{}
			scratch.seenPackageClaimOrder = append(scratch.seenPackageClaimOrder, spent)
			if coin, ok := preBlockUtxos(spent); ok {
				if coin.Coinbase && (context.SpendHeight < coin.CreatedHeight || context.SpendHeight-coin.CreatedHeight < context.Params.CoinbaseMaturity) {
					return 0, false
				}
				continue
			}
			if _, ok := currentUtxos.Lookup(spent); ok {
				continue
			}
			if _, ok := createdInPackage[spent]; !ok {
				return 0, false
			}
		}
		for _, leaf := range entry.CreatedLeaves {
			createdInPackage[leaf.OutPoint] = struct{}{}
		}
	}
	// Selection runs only over mempool entries that already passed admission
	// validation. Rechecking signatures here made template build crypto-bound,
	// while full block validation still performs the authoritative verification
	// before any locally mined block can be accepted.
	var totalFees uint64
	for _, entry := range entries {
		totalFees += entry.Summary.Fee
		for _, spent := range entry.SpentOutPoints {
			claimed[spent] = struct{}{}
		}
		applyTxNoUndo(currentUtxos, entry.SpentOutPoints, entry.CreatedLeaves)
	}
	return totalFees, true
}

func applyTxNoUndo(utxos *consensus.UtxoOverlay, spent []types.OutPoint, created []utreexo.UtxoLeaf) {
	for _, outPoint := range spent {
		utxos.Spend(outPoint)
	}
	for _, leaf := range created {
		utxos.Set(leaf.OutPoint, consensus.UtxoEntryFromLeaf(leaf))
	}
}

func selectionSnapshotForEntry(entry *Entry) SnapshotEntry {
	snapshot := snapshotForEntry(entry)
	// Admission prepares these deltas once and treats them as immutable for the
	// lifetime of the entry. Selection snapshots can therefore share the backing
	// slices instead of cloning every spend/create vector on each frontier rebuild.
	snapshot.SpentOutPoints = entry.SpentOutPoints
	snapshot.CreatedLeaves = entry.CreatedLeaves
	return snapshot
}

func (p *Pool) runSelectionSnapshot(snapshot selectionSnapshot, scratch *selectionScratch, included map[[32]byte]struct{}, tryInclude func(filtered []SnapshotEntry, filteredSize int, filteredFee uint64) bool) {
	if len(snapshot.candidates) == 0 {
		return
	}
	if snapshot.wakeByEntry == nil {
		for _, candidate := range snapshot.candidates {
			filtered, filteredSize, filteredFee := filterCandidateEntriesInto(scratch, candidate, included)
			if len(filtered) == 0 {
				continue
			}
			if !tryInclude(filtered, filteredSize, filteredFee) {
				continue
			}
		}
		return
	}
	queued, completed, queue := scratch.prepareWakeState(len(snapshot.candidates))
	for idx := range snapshot.candidates {
		queue = append(queue, idx)
		queued[idx] = true
	}
	for head := 0; head < len(queue); head++ {
		idx := queue[head]
		queued[idx] = false
		if completed[idx] {
			continue
		}
		candidate := snapshot.candidates[idx]
		filtered, filteredSize, filteredFee := filterCandidateEntriesInto(scratch, candidate, included)
		if len(filtered) == 0 {
			completed[idx] = true
			continue
		}
		if !tryInclude(filtered, filteredSize, filteredFee) {
			continue
		}
		completed[idx] = true
		for _, entry := range filtered {
			for _, wakeIdx := range snapshot.wakeByEntry[entry.TxID] {
				if completed[wakeIdx] || queued[wakeIdx] {
					continue
				}
				queue = append(queue, wakeIdx)
				queued[wakeIdx] = true
			}
		}
	}
	scratch.queue = queue
}

func candidateLess(left, right packageCandidate) bool {
	leftSize := uint64(left.Size)
	rightSize := uint64(right.Size)
	leftHi, leftLo := bits.Mul64(left.Fee, rightSize)
	rightHi, rightLo := bits.Mul64(right.Fee, leftSize)
	if leftHi != rightHi {
		return leftHi > rightHi
	}
	if leftLo != rightLo {
		return leftLo > rightLo
	}
	if left.Fee != right.Fee {
		return left.Fee > right.Fee
	}
	return bytes.Compare(left.TxID[:], right.TxID[:]) < 0
}
