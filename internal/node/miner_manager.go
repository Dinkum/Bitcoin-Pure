package node

import (
	"bytes"
	"encoding/hex"
	"errors"
	"log/slog"
	"math"
	"math/bits"
	"strings"
	"sync"
	"time"

	"bitcoin-pure/internal/consensus"
	"bitcoin-pure/internal/mempool"
	"bitcoin-pure/internal/types"
	"bitcoin-pure/internal/utreexo"
)

// minerManager owns block-template cache state, invalidation, and worker mining.
type minerManager struct {
	svc *Service

	buildMu            sync.Mutex
	manualMu           sync.Mutex
	templateMu         sync.Mutex
	templateGeneration uint64
	template           *blockTemplateCache
	templateStats      templateBuildTelemetry
}

type blockTemplateCache struct {
	tipHash         [32]byte
	mempoolEpoch    uint64
	builtAt         time.Time
	block           types.Block
	selected        []mempool.SnapshotEntry
	selectedTxs     []types.Transaction
	selectedTxIDs   [][32]byte
	selectedAuthIDs [][32]byte
	totalFees       uint64
	usedTxBytes     int
	baseLookup      consensus.UtxoLookup
	selectionView   *consensus.UtxoOverlay
	selectionAcc    *utreexo.Accumulator
}

type templateBuildTelemetry struct {
	mu                 sync.Mutex
	cacheHits          int
	rebuilds           int
	fullBuilds         int
	appendExtends      int
	noChangeRefreshes  int
	frontierCandidates int
	invalidations      int
	interruptions      int
	lastBuildAt        time.Time
	lastReason         string
}

type chainSelectionSnapshot struct {
	tipHash        [32]byte
	height         uint64
	tipHeader      types.BlockHeader
	medianTimePast uint64
	blockSizeState consensus.BlockSizeState
	utxoLookup     consensus.UtxoLookup
	utxoAcc        *utreexo.Accumulator
}

type chainTemplateContext struct {
	tipHash        [32]byte
	height         uint64
	tipHeader      types.BlockHeader
	medianTimePast uint64
	blockSizeState consensus.BlockSizeState
}

func (m *minerManager) currentTemplateGeneration() uint64 {
	m.templateMu.Lock()
	defer m.templateMu.Unlock()
	return m.templateGeneration
}

func (m *minerManager) invalidateBlockTemplate(reason string) {
	m.templateMu.Lock()
	m.templateGeneration++
	if reason != "tx_admission" {
		m.template = nil
	}
	m.templateMu.Unlock()
	m.templateStats.noteInvalidation(reason)
}

func (m *minerManager) BuildBlockTemplate() (types.Block, error) {
	block, _, _, err := m.buildBlockTemplateWithGeneration()
	if err != nil {
		return types.Block{}, err
	}
	block = cloneBlock(block)
	for i := range block.Txs {
		block.Txs[i] = cloneTransaction(block.Txs[i])
	}
	return block, nil
}

func (m *minerManager) BuildBenchmarkBlockTemplate(maxTxs int) (types.Block, error) {
	snapshot, err := m.chainSelectionSnapshot()
	if err != nil {
		return types.Block{}, err
	}
	block, _, _, _, _, _, _, _, _, _, err := m.buildBlockCandidate(snapshot, maxTxs)
	return block, err
}

func (m *minerManager) buildBlockTemplateWithGeneration() (types.Block, *utreexo.Accumulator, uint64, error) {
	for {
		before, _ := m.svc.chainState.tipSnapshot()
		block, acc, generation, err := m.buildBlockTemplate()
		if m.stopping() {
			return types.Block{}, nil, 0, ErrServiceStopping
		}
		current, ok := m.svc.chainState.tipSnapshot()
		if ok && ((err == nil && block.Header.PrevBlockHash != current.TipHash) ||
			(err != nil && before.TipHash != current.TipHash)) {
			continue
		}
		return block, acc, generation, err
	}
}

func (m *minerManager) buildBlockTemplate() (types.Block, *utreexo.Accumulator, uint64, error) {
	// Waiters recheck the cache after a build. Invalidation stays independent.
	m.buildMu.Lock()
	defer m.buildMu.Unlock()
	startedAt := time.Now()
	if m.stopping() {
		return types.Block{}, nil, 0, ErrServiceStopping
	}
	if m.svc.cfg.MinerPubKey == ([32]byte{}) {
		return types.Block{}, nil, 0, errors.New("miner pubkey is required for block template assembly")
	}
	ctx, err := m.chainTemplateContext()
	if err != nil {
		return types.Block{}, nil, 0, err
	}
	if m.stopping() {
		return types.Block{}, nil, 0, ErrServiceStopping
	}
	generation := m.currentTemplateGeneration()
	mempoolEpoch := m.svc.pool.Epoch()
	if cached, selectionAcc, ok := m.cachedBlockTemplate(ctx.tipHash, mempoolEpoch); ok {
		if err := m.svc.refreshMiningTimestamp(&cached.Header, ctx.medianTimePast); err != nil {
			return types.Block{}, nil, 0, err
		}
		if m.stopping() {
			return types.Block{}, nil, 0, ErrServiceStopping
		}
		m.templateStats.noteCacheHit(m.svc.pool.SelectionCandidateCount())
		m.svc.perf.noteTemplateDuration(time.Since(startedAt))
		m.svc.logger.Debug("template ready",
			slog.String("mode", "cached"),
			slog.Uint64("generation", generation),
			slog.Uint64("next_height", ctx.height+1),
			slog.Int("txs", len(cached.Txs)),
			slog.Duration("template_duration", time.Since(startedAt)),
		)
		return cached, selectionAcc, generation, nil
	}
	if block, selectionAcc, ok, err := m.extendBlockTemplate(ctx, mempoolEpoch); err != nil {
		return types.Block{}, nil, 0, err
	} else if ok {
		if m.stopping() {
			return types.Block{}, nil, 0, ErrServiceStopping
		}
		m.svc.noteTemplateRebuild()
		m.svc.perf.noteTemplateDuration(time.Since(startedAt))
		m.svc.logger.Debug("template ready",
			slog.String("mode", "extended"),
			slog.Uint64("generation", generation),
			slog.Uint64("next_height", ctx.height+1),
			slog.Int("txs", len(block.Txs)),
			slog.Duration("template_duration", time.Since(startedAt)),
		)
		return block, selectionAcc, generation, nil
	}
	snapshot, err := m.chainSelectionSnapshot()
	if err != nil {
		return types.Block{}, nil, 0, err
	}
	if m.stopping() {
		return types.Block{}, nil, 0, ErrServiceStopping
	}
	block, selectedEntries, selectedTxs, selectedTxIDs, selectedAuthIDs, totalFees, usedTxBytes, baseLookup, selectionView, selectionAcc, err := m.buildBlockCandidate(snapshot, 0)
	if err != nil {
		return types.Block{}, nil, 0, err
	}
	if m.stopping() {
		return types.Block{}, nil, 0, ErrServiceStopping
	}
	m.storeBlockTemplate(snapshot.tipHash, mempoolEpoch, block, selectedEntries, selectedTxs, selectedTxIDs, selectedAuthIDs, totalFees, usedTxBytes, baseLookup, selectionView, selectionAcc)
	m.templateStats.noteFullBuild(m.svc.pool.SelectionCandidateCount())
	m.svc.noteTemplateRebuild()
	m.svc.perf.noteTemplateDuration(time.Since(startedAt))
	m.svc.logger.Debug("template ready",
		slog.String("mode", "rebuilt"),
		slog.Uint64("generation", generation),
		slog.Uint64("next_height", snapshot.height+1),
		slog.Int("txs", len(block.Txs)),
		slog.Duration("template_duration", time.Since(startedAt)),
	)
	return block, selectionAcc, generation, nil
}

type nonceRange struct{ first, last uint64 }

// Split all 2^64 nonces, including the remainder, without overflowing uint64.
// Slot zero belongs to manual mining. Continuous workers use the other slots.
func miningRange(slot, slots uint64) nonceRange {
	first, _ := bits.Div64(slot, 0, slots)
	last := uint64(math.MaxUint64)
	if slot+1 < slots {
		next, _ := bits.Div64(slot+1, 0, slots)
		last = next - 1
	}
	return nonceRange{first, last}
}

func (m *minerManager) minerLoop(workerID int) {
	span := miningRange(uint64(workerID)+1, uint64(m.svc.cfg.MinerWorkers)+1)
	for {
		select {
		case <-m.svc.stopCh:
			return
		default:
		}
		hash, err := m.mineOneBlock(span)
		if err != nil {
			if errors.Is(err, ErrServiceStopping) {
				return
			}
			if errors.Is(err, ErrNoTip) {
				select {
				case <-m.svc.stopCh:
					return
				case <-time.After(100 * time.Millisecond):
				}
				continue
			}
			m.svc.logger.Warn("continuous mining failed", slog.Int("worker", workerID), slog.Any("error", err))
			select {
			case <-m.svc.stopCh:
				return
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}
		m.svc.logger.Debug("miner worker found block", slog.Int("worker", workerID), slog.String("hash", hex.EncodeToString(hash[:])))
	}
}

func (m *minerManager) mineOneBlock(span nonceRange) ([32]byte, error) {
	for {
		if m.stopping() {
			return [32]byte{}, ErrServiceStopping
		}
		block, selectionAcc, generation, err := m.buildBlockTemplateWithGeneration()
		if err != nil {
			return [32]byte{}, err
		}
		if m.stopping() {
			return [32]byte{}, ErrServiceStopping
		}
		block, fresh, err := m.svc.mineBlockTemplate(block, selectionAcc, generation, span)
		if err != nil {
			return [32]byte{}, err
		}
		if m.stopping() {
			return [32]byte{}, ErrServiceStopping
		}
		if !fresh {
			m.templateStats.noteInterruption()
			m.svc.noteTemplateInterruption()
			continue
		}
		hash, _, err := m.svc.acceptMinedBlock(block)
		if err == nil {
			return hash, nil
		}
		if errors.Is(err, ErrNoTip) {
			return [32]byte{}, err
		}
		if strings.Contains(err.Error(), "stale template") {
			continue
		}
		return [32]byte{}, err
	}
}

func (m *minerManager) stopping() bool {
	select {
	case <-m.svc.stopCh:
		return true
	default:
		return false
	}
}

func templateTxBudget(state consensus.BlockSizeState, params consensus.ChainParams) int {
	limit := int(consensus.NextBlockSizeLimit(state, params))
	// Reserve space for the header, transaction count and coinbase.
	if limit > 1024 {
		return limit - 1024
	}
	return limit
}

func (m *minerManager) buildBlockCandidate(snapshot chainSelectionSnapshot, maxTxs int) (types.Block, []mempool.SnapshotEntry, []types.Transaction, [][32]byte, [][32]byte, uint64, int, consensus.UtxoLookup, *consensus.UtxoOverlay, *utreexo.Accumulator, error) {
	startedAt := time.Now()
	if m.stopping() {
		return types.Block{}, nil, nil, nil, nil, 0, 0, nil, nil, nil, ErrServiceStopping
	}
	baseLookup := snapshot.utxoLookup
	maxTemplateBytes := templateTxBudget(snapshot.blockSizeState, consensus.ParamsForProfile(m.svc.cfg.Profile))
	selectStartedAt := time.Now()
	selectedEntries, totalFees, selectionView := m.svc.pool.SelectForBlockOverlayWithLookupLimit(baseLookup, consensus.TxValidationContext{
		Params:      consensus.ParamsForProfile(m.svc.cfg.Profile),
		SpendHeight: snapshot.height + 1,
	}, consensus.DefaultConsensusRules(), maxTemplateBytes, maxTxs)
	if m.stopping() {
		return types.Block{}, nil, nil, nil, nil, 0, 0, nil, nil, nil, ErrServiceStopping
	}
	m.svc.perf.noteTemplateSelectDuration(time.Since(selectStartedAt))
	selectedTxs, selectedTxIDs, selectedAuthIDs, usedTxBytes := buildSelectedTemplateVectors(selectedEntries)
	if m.stopping() {
		return types.Block{}, nil, nil, nil, nil, 0, 0, nil, nil, nil, ErrServiceStopping
	}
	selectedSpends, selectedLeaves := selectedEntryAccumulatorDeltas(selectedEntries)
	accStartedAt := time.Now()
	selectionAcc, err := snapshot.utxoAcc.Apply(selectedSpends, selectedLeaves)
	m.svc.perf.noteTemplateAccumulateDuration(time.Since(accStartedAt))
	if err != nil {
		return types.Block{}, nil, nil, nil, nil, 0, 0, nil, nil, nil, err
	}
	if m.stopping() {
		return types.Block{}, nil, nil, nil, nil, 0, 0, nil, nil, nil, ErrServiceStopping
	}
	assembleStartedAt := time.Now()
	block, err := m.assembleBlockTemplate(chainTemplateContext{
		tipHash:        snapshot.tipHash,
		height:         snapshot.height,
		tipHeader:      snapshot.tipHeader,
		medianTimePast: snapshot.medianTimePast,
		blockSizeState: snapshot.blockSizeState,
	}, selectedTxs, selectedTxIDs, selectedAuthIDs, totalFees, selectionAcc)
	m.svc.perf.noteTemplateAssembleDuration(time.Since(assembleStartedAt))
	if err != nil {
		return types.Block{}, nil, nil, nil, nil, 0, 0, nil, nil, nil, err
	}
	if m.stopping() {
		return types.Block{}, nil, nil, nil, nil, 0, 0, nil, nil, nil, ErrServiceStopping
	}
	m.svc.logger.Debug("building block candidate",
		slog.Uint64("next_height", snapshot.height+1),
		slog.Int("selected_txs", len(selectedEntries)),
		slog.Uint64("total_fees", totalFees),
		slog.Duration("template_duration", time.Since(startedAt)),
	)
	return block, selectedEntries, selectedTxs, selectedTxIDs, selectedAuthIDs, totalFees, usedTxBytes, baseLookup, selectionView, selectionAcc, nil
}

func (m *minerManager) assembleBlockTemplate(ctx chainTemplateContext, selectedTxs []types.Transaction, selectedTxIDs [][32]byte, selectedAuthIDs [][32]byte, totalFees uint64, selectionAcc *utreexo.Accumulator) (types.Block, error) {
	params := consensus.ParamsForProfile(m.svc.cfg.Profile)
	nextTimestamp, err := m.svc.nextMiningTimestamp(ctx.medianTimePast)
	if err != nil {
		return types.Block{}, err
	}
	nbits, err := consensus.NextWorkRequired(consensus.PrevBlockContext{Height: ctx.height, Header: ctx.tipHeader}, params)
	if err != nil {
		return types.Block{}, err
	}

	coinbase := coinbaseTxForHeight(ctx.height+1, []types.TxOutput{{
		ValueAtoms: consensus.SubsidyAtoms(ctx.height+1, params) + totalFees,
		PubKey:     m.svc.cfg.MinerPubKey,
	}})
	coinbaseTxID := consensus.TxID(&coinbase)
	coinbaseAuthID := consensus.AuthID(&coinbase)

	txs := make([]types.Transaction, 0, len(selectedTxs)+1)
	txids := make([][32]byte, 0, len(selectedTxIDs)+1)
	authids := make([][32]byte, 0, len(selectedAuthIDs)+1)
	txs = append(txs, coinbase)
	txids = append(txids, coinbaseTxID)
	authids = append(authids, coinbaseAuthID)
	txs = append(txs, selectedTxs...)
	txids = append(txids, selectedTxIDs...)
	authids = append(authids, selectedAuthIDs...)
	txRoot, authRoot := consensus.BuildBlockRootsFromIDs(txids, authids)
	finalAcc, err := selectionAcc.Apply(nil, coinbaseLeaves(coinbaseTxID, coinbase.Base.Outputs))
	if err != nil {
		return types.Block{}, err
	}
	header := types.BlockHeader{
		Version:        1,
		PrevBlockHash:  ctx.tipHash,
		MerkleTxIDRoot: txRoot,
		MerkleAuthRoot: authRoot,
		UTXORoot:       finalAcc.Root(),
		Timestamp:      nextTimestamp,
		NBits:          nbits,
	}
	return types.Block{Header: header, Txs: txs}, nil
}

func (m *minerManager) chainTemplateContext() (chainTemplateContext, error) {
	m.svc.stateMu.RLock()
	defer m.svc.stateMu.RUnlock()
	view, ok := m.svc.chainState.sharedCommittedView()
	if !ok {
		return chainTemplateContext{}, ErrNoTip
	}
	return chainTemplateContext{
		tipHash:        view.TipHash,
		height:         view.Height,
		tipHeader:      view.TipHeader,
		medianTimePast: view.MedianTimePast,
		blockSizeState: view.BlockSizeState,
	}, nil
}

func (m *minerManager) chainSelectionSnapshot() (chainSelectionSnapshot, error) {
	m.svc.stateMu.RLock()
	defer m.svc.stateMu.RUnlock()
	view, ok := m.svc.chainState.sharedCommittedView()
	if !ok {
		return chainSelectionSnapshot{}, ErrNoTip
	}
	return chainSelectionSnapshot{
		tipHash:        view.TipHash,
		height:         view.Height,
		tipHeader:      view.TipHeader,
		medianTimePast: view.MedianTimePast,
		blockSizeState: view.BlockSizeState,
		utxoLookup:     m.svc.chainState.Store().UTXOLookupFunc(),
		utxoAcc:        view.UTXOAcc,
	}, nil
}

func (m *minerManager) cachedBlockTemplate(tipHash [32]byte, mempoolEpoch uint64) (types.Block, *utreexo.Accumulator, bool) {
	m.templateMu.Lock()
	defer m.templateMu.Unlock()
	if m.template == nil || m.template.tipHash != tipHash || m.template.mempoolEpoch != mempoolEpoch {
		return types.Block{}, nil, false
	}
	return cloneBlock(m.template.block), m.template.selectionAcc, true
}

func (m *minerManager) extendBlockTemplate(ctx chainTemplateContext, mempoolEpoch uint64) (types.Block, *utreexo.Accumulator, bool, error) {
	m.templateMu.Lock()
	defer m.templateMu.Unlock()
	if m.template == nil || m.template.tipHash != ctx.tipHash || m.template.mempoolEpoch >= mempoolEpoch {
		return types.Block{}, nil, false, nil
	}
	maxTemplateBytes := templateTxBudget(ctx.blockSizeState, consensus.ParamsForProfile(m.svc.cfg.Profile))
	if m.template.usedTxBytes >= maxTemplateBytes {
		return types.Block{}, nil, false, nil
	}
	appendSelectStartedAt := time.Now()
	added, addedFees, ok := m.svc.pool.TryExtendTemplate(m.template.baseLookup, m.template.selectionView, consensus.TxValidationContext{
		Params:      consensus.ParamsForProfile(m.svc.cfg.Profile),
		SpendHeight: ctx.height + 1,
	}, consensus.DefaultConsensusRules(), maxTemplateBytes, m.template.selected)
	m.svc.perf.noteTemplateSelectDuration(time.Since(appendSelectStartedAt))
	if !ok {
		return types.Block{}, nil, false, nil
	}
	if len(added) == 0 {
		assembleStartedAt := time.Now()
		block, err := m.assembleBlockTemplate(ctx, m.template.selectedTxs, m.template.selectedTxIDs, m.template.selectedAuthIDs, m.template.totalFees, m.template.selectionAcc)
		m.svc.perf.noteTemplateAssembleDuration(time.Since(assembleStartedAt))
		if err != nil {
			return types.Block{}, nil, false, err
		}
		m.template.mempoolEpoch = mempoolEpoch
		m.template.block = cloneBlock(block)
		m.template.builtAt = time.Now()
		m.templateStats.noteNoChangeRefresh(m.svc.pool.SelectionCandidateCount())
		m.templateStats.noteBuildTime(m.template.builtAt)
		return cloneBlock(m.template.block), m.template.selectionAcc, true, nil
	}

	m.template.selected = mergeSnapshotEntriesByTxID(m.template.selected, added)
	m.template.selectedTxs, m.template.selectedTxIDs, m.template.selectedAuthIDs = mergeSelectedTemplateVectors(m.template.selectedTxs, m.template.selectedTxIDs, m.template.selectedAuthIDs, added)
	m.template.totalFees += addedFees
	for _, entry := range added {
		m.template.usedTxBytes += entry.Size
	}
	addedSpends, addedLeaves := selectedEntryAccumulatorDeltas(added)
	accStartedAt := time.Now()
	nextAcc, err := m.template.selectionAcc.Apply(addedSpends, addedLeaves)
	m.svc.perf.noteTemplateAccumulateDuration(time.Since(accStartedAt))
	if err != nil {
		// Selection has already updated the overlay; discard this incomplete candidate.
		m.template = nil
		return types.Block{}, nil, false, err
	}
	m.template.selectionAcc = nextAcc
	assembleStartedAt := time.Now()
	block, err := m.assembleBlockTemplate(ctx, m.template.selectedTxs, m.template.selectedTxIDs, m.template.selectedAuthIDs, m.template.totalFees, m.template.selectionAcc)
	m.svc.perf.noteTemplateAssembleDuration(time.Since(assembleStartedAt))
	if err != nil {
		// Selection has already updated the overlay; discard this incomplete candidate.
		m.template = nil
		return types.Block{}, nil, false, err
	}
	m.template.block = cloneBlock(block)
	m.template.mempoolEpoch = mempoolEpoch
	m.template.builtAt = time.Now()
	m.templateStats.noteAppendExtend(m.svc.pool.SelectionCandidateCount())
	m.templateStats.noteBuildTime(m.template.builtAt)
	return cloneBlock(m.template.block), m.template.selectionAcc, true, nil
}

func (m *minerManager) storeBlockTemplate(tipHash [32]byte, mempoolEpoch uint64, block types.Block, selected []mempool.SnapshotEntry, selectedTxs []types.Transaction, selectedTxIDs [][32]byte, selectedAuthIDs [][32]byte, totalFees uint64, usedTxBytes int, baseLookup consensus.UtxoLookup, selectionView *consensus.UtxoOverlay, selectionAcc *utreexo.Accumulator) {
	m.templateMu.Lock()
	defer m.templateMu.Unlock()
	if m.template != nil && m.template.tipHash == tipHash && m.template.mempoolEpoch > mempoolEpoch {
		return
	}
	m.template = &blockTemplateCache{
		tipHash:         tipHash,
		mempoolEpoch:    mempoolEpoch,
		builtAt:         time.Now(),
		block:           cloneBlock(block),
		selected:        append([]mempool.SnapshotEntry(nil), selected...),
		selectedTxs:     append([]types.Transaction(nil), selectedTxs...),
		selectedTxIDs:   append([][32]byte(nil), selectedTxIDs...),
		selectedAuthIDs: append([][32]byte(nil), selectedAuthIDs...),
		totalFees:       totalFees,
		usedTxBytes:     usedTxBytes,
		baseLookup:      baseLookup,
		selectionView:   selectionView,
		selectionAcc:    selectionAcc,
	}
	m.templateStats.noteBuildTime(m.template.builtAt)
}

func (m *minerManager) BlockTemplateStats() BlockTemplateStats {
	return m.templateStats.snapshot()
}

func (m *minerManager) cachedTemplateTxCount() int {
	m.templateMu.Lock()
	defer m.templateMu.Unlock()
	if m.template == nil {
		return -1
	}
	return max(len(m.template.block.Txs)-1, 0)
}

func (m *minerManager) cachedTemplateFeeLine() dashboardCandidateFeeLine {
	m.templateMu.Lock()
	defer m.templateMu.Unlock()
	if m.template == nil {
		return dashboardCandidateFeeLine{}
	}
	line := dashboardCandidateFeeLine{
		Available: true,
		TotalTxs:  len(m.template.selected),
	}
	if len(m.template.selected) == 0 {
		return line
	}
	fees := make([]uint64, 0, len(m.template.selected))
	for _, entry := range m.template.selected {
		rate := uint64(0)
		if entry.Size > 0 {
			rate = (entry.Fee * 1000) / uint64(entry.Size)
		}
		fees = append(fees, rate)
		if entry.Fee > 0 {
			line.PaidTxs++
		}
	}
	line.MedianFee, line.LowFee, line.HighFee = summarizeFeeSet(fees)
	return line
}

func (t *templateBuildTelemetry) noteCacheHit(frontierCandidates int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.cacheHits++
	t.frontierCandidates = frontierCandidates
}

func (t *templateBuildTelemetry) noteFullBuild(frontierCandidates int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rebuilds++
	t.fullBuilds++
	t.frontierCandidates = frontierCandidates
}

func (t *templateBuildTelemetry) noteAppendExtend(frontierCandidates int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rebuilds++
	t.appendExtends++
	t.frontierCandidates = frontierCandidates
}

func (t *templateBuildTelemetry) noteNoChangeRefresh(frontierCandidates int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.noChangeRefreshes++
	t.frontierCandidates = frontierCandidates
}

func (t *templateBuildTelemetry) noteInvalidation(reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.invalidations++
	t.lastReason = reason
}

func (t *templateBuildTelemetry) noteInterruption() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.interruptions++
	t.lastReason = "interrupted"
}

func (t *templateBuildTelemetry) noteBuildTime(at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lastBuildAt = at
}

func (t *templateBuildTelemetry) snapshot() BlockTemplateStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	lastBuildAgeMS := 0
	if !t.lastBuildAt.IsZero() {
		lastBuildAgeMS = int(time.Since(t.lastBuildAt) / time.Millisecond)
	}
	return BlockTemplateStats{
		CacheHits:          t.cacheHits,
		Rebuilds:           t.rebuilds,
		FullBuilds:         t.fullBuilds,
		AppendExtends:      t.appendExtends,
		NoChangeRefreshes:  t.noChangeRefreshes,
		FrontierCandidates: t.frontierCandidates,
		Invalidations:      t.invalidations,
		Interruptions:      t.interruptions,
		LastBuildAgeMS:     lastBuildAgeMS,
		LastReason:         t.lastReason,
	}
}

func cloneBlock(block types.Block) types.Block {
	out := block
	if len(block.Txs) != 0 {
		out.Txs = append([]types.Transaction(nil), block.Txs...)
	}
	return out
}

func mergeSnapshotEntriesByTxID(left, right []mempool.SnapshotEntry) []mempool.SnapshotEntry {
	if len(left) == 0 {
		return append([]mempool.SnapshotEntry(nil), right...)
	}
	if len(right) == 0 {
		return left
	}
	merged := make([]mempool.SnapshotEntry, 0, len(left)+len(right))
	i, j := 0, 0
	for i < len(left) && j < len(right) {
		if bytes.Compare(left[i].TxID[:], right[j].TxID[:]) <= 0 {
			merged = append(merged, left[i])
			i++
			continue
		}
		merged = append(merged, right[j])
		j++
	}
	merged = append(merged, left[i:]...)
	merged = append(merged, right[j:]...)
	return merged
}

func selectedEntryAccumulatorDeltas(entries []mempool.SnapshotEntry) ([]types.OutPoint, []utreexo.UtxoLeaf) {
	if len(entries) == 0 {
		return nil, nil
	}
	totalSpent := 0
	totalCreated := 0
	for _, entry := range entries {
		totalSpent += len(entry.SpentOutPoints)
		totalCreated += len(entry.CreatedLeaves)
	}
	spent := make([]types.OutPoint, 0, totalSpent)
	if totalCreated == 0 {
		for _, entry := range entries {
			spent = append(spent, entry.SpentOutPoints...)
		}
		return spent, nil
	}
	createdByOutPoint := make(map[types.OutPoint]utreexo.UtxoLeaf, totalCreated)
	createdOrder := make([]types.OutPoint, 0, totalCreated)
	for _, entry := range entries {
		for _, leaf := range entry.CreatedLeaves {
			createdByOutPoint[leaf.OutPoint] = leaf
			createdOrder = append(createdOrder, leaf.OutPoint)
		}
	}
	for _, entry := range entries {
		for _, outPoint := range entry.SpentOutPoints {
			// Template selection is an atomic candidate set. Outputs created and
			// spent inside that same set never exist in the pre-block
			// accumulator, so they cancel out before the batch Apply.
			if _, ok := createdByOutPoint[outPoint]; ok {
				delete(createdByOutPoint, outPoint)
				continue
			}
			spent = append(spent, outPoint)
		}
	}
	created := make([]utreexo.UtxoLeaf, 0, len(createdByOutPoint))
	for _, outPoint := range createdOrder {
		if leaf, ok := createdByOutPoint[outPoint]; ok {
			created = append(created, leaf)
		}
	}
	return spent, created
}

func buildSelectedTemplateVectors(entries []mempool.SnapshotEntry) ([]types.Transaction, [][32]byte, [][32]byte, int) {
	if len(entries) == 0 {
		return nil, nil, nil, 0
	}
	txs := make([]types.Transaction, 0, len(entries))
	txids := make([][32]byte, 0, len(entries))
	authids := make([][32]byte, 0, len(entries))
	usedTxBytes := 0
	for _, entry := range entries {
		txs = append(txs, entry.Tx)
		txids = append(txids, entry.TxID)
		authids = append(authids, entry.AuthID)
		usedTxBytes += entry.Size
	}
	return txs, txids, authids, usedTxBytes
}

func mergeSelectedTemplateVectors(leftTxs []types.Transaction, leftTxIDs [][32]byte, leftAuthIDs [][32]byte, right []mempool.SnapshotEntry) ([]types.Transaction, [][32]byte, [][32]byte) {
	if len(leftTxs) == 0 {
		txs, txids, authids, _ := buildSelectedTemplateVectors(right)
		return txs, txids, authids
	}
	if len(right) == 0 {
		return leftTxs, leftTxIDs, leftAuthIDs
	}
	mergedTxs := make([]types.Transaction, 0, len(leftTxs)+len(right))
	mergedTxIDs := make([][32]byte, 0, len(leftTxIDs)+len(right))
	mergedAuthIDs := make([][32]byte, 0, len(leftAuthIDs)+len(right))
	i, j := 0, 0
	for i < len(leftTxIDs) && j < len(right) {
		if bytes.Compare(leftTxIDs[i][:], right[j].TxID[:]) <= 0 {
			mergedTxs = append(mergedTxs, leftTxs[i])
			mergedTxIDs = append(mergedTxIDs, leftTxIDs[i])
			mergedAuthIDs = append(mergedAuthIDs, leftAuthIDs[i])
			i++
			continue
		}
		mergedTxs = append(mergedTxs, right[j].Tx)
		mergedTxIDs = append(mergedTxIDs, right[j].TxID)
		mergedAuthIDs = append(mergedAuthIDs, right[j].AuthID)
		j++
	}
	mergedTxs = append(mergedTxs, leftTxs[i:]...)
	mergedTxIDs = append(mergedTxIDs, leftTxIDs[i:]...)
	mergedAuthIDs = append(mergedAuthIDs, leftAuthIDs[i:]...)
	for ; j < len(right); j++ {
		mergedTxs = append(mergedTxs, right[j].Tx)
		mergedTxIDs = append(mergedTxIDs, right[j].TxID)
		mergedAuthIDs = append(mergedAuthIDs, right[j].AuthID)
	}
	return mergedTxs, mergedTxIDs, mergedAuthIDs
}
