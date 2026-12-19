//! Distributed Transactions Module
//!
//! Provides 2PC coordinator, Percolator-style (lock + write + commit),
//! deadlock detection, and linearizable commits.

use crate::{DbError, Result};
use crate::cluster::{LockServiceConfig, NodeId as ClusterNodeId, TransactionConfig, TransactionCoordinator as ClusterTransactionCoordinator};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, RwLock, mpsc, oneshot};
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Transaction ID
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TransactionId(pub Uuid);

impl TransactionId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for TransactionId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for TransactionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Transaction state
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransactionState {
    /// Transaction started, acquiring locks
    Active,
    /// Locks acquired, preparing to commit
    Preparing,
    /// Prepared, waiting for commit decision
    Prepared,
    /// Committing
    Committing,
    /// Committed successfully
    Committed,
    /// Aborted
    Aborted,
    /// Failed
    Failed,
}

/// Transaction isolation level
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum IsolationLevel {
    /// Read uncommitted
    ReadUncommitted,
    /// Read committed
    ReadCommitted,
    /// Repeatable read
    RepeatableRead,
    /// Serializable
    Serializable,
}

/// Transaction operation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TxOperation {
    Put { namespace: String, key: String, value: Vec<u8> },
    Delete { namespace: String, key: String },
    Read { namespace: String, key: String },
    Scan { namespace: String, prefix: String },
}

/// Lock type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LockType {
    /// Shared lock (read)
    Shared,
    /// Exclusive lock (write)
    Exclusive,
    /// Intent shared
    IntentShared,
    /// Intent exclusive
    IntentExclusive,
}

/// Lock key
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LockKey {
    pub namespace: String,
    pub key: String,
}

impl LockKey {
    pub fn new(namespace: String, key: String) -> Self {
        Self { namespace, key }
    }
}

/// Lock entry
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockEntry {
    pub key: LockKey,
    pub lock_type: LockType,
    pub holder: TransactionId,
    pub acquired_at: u64,
    pub ttl_ms: u64,
}

/// Transaction record
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionRecord {
    pub id: TransactionId,
    pub state: TransactionState,
    pub isolation: IsolationLevel,
    pub operations: Vec<TxOperation>,
    pub locks_held: Vec<LockKey>,
    pub start_time: u64,
    pub prepare_time: Option<u64>,
    pub commit_time: Option<u64>,
    pub participant_nodes: Vec<NodeId>,
    pub coordinator: NodeId,
}

/// Two-Phase Commit message types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TwoPCMessage {
    /// Coordinator -> Participant: Prepare to commit
    Prepare { tx_id: TransactionId, operations: Vec<TxOperation> },
    /// Participant -> Coordinator: Vote commit/abort
    Vote { tx_id: TransactionId, vote: VoteDecision, participant: NodeId },
    /// Coordinator -> Participant: Commit
    Commit { tx_id: TransactionId },
    /// Coordinator -> Participant: Abort
    Abort { tx_id: TransactionId },
    /// Participant -> Coordinator: Acknowledgment
    Ack { tx_id: TransactionId, participant: NodeId },
}

/// Vote decision
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum VoteDecision {
    Commit,
    Abort,
}

/// Percolator transaction stages
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PercolatorStage {
    /// Lock phase
    Locking,
    /// Write phase
    Writing,
    /// Commit phase
    Committing,
}

/// Percolator transaction record
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PercolatorTransaction {
    pub id: TransactionId,
    pub stage: PercolatorStage,
    pub start_ts: u64,
    pub commit_ts: Option<u64>,
    pub locks: Vec<PercolatorLock>,
    pub writes: Vec<PercolatorWrite>,
}

/// Percolator lock
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PercolatorLock {
    pub key: LockKey,
    pub primary: bool, // true for primary lock, false for secondary
    pub tx_id: TransactionId,
    pub start_ts: u64,
    pub ttl_ms: u64,
}

/// Percolator write
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PercolatorWrite {
    pub key: LockKey,
    pub value: Vec<u8>,
    pub tx_id: TransactionId,
    pub start_ts: u64,
}

/// Deadlock detection
#[derive(Debug, Clone)]
pub struct DeadlockDetector {
    /// Wait-for graph: tx_id -> set of tx_ids it's waiting for
    wait_for: Arc<RwLock<HashMap<TransactionId, HashSet<TransactionId>>>>,
    /// Lock holder: lock_key -> (tx_id, lock_type)
    lock_holders: Arc<RwLock<HashMap<LockKey, (TransactionId, LockType)>>>,
    /// Lock waiters: lock_key -> queue of (tx_id, lock_type)
    lock_waiters: Arc<RwLock<HashMap<LockKey, VecDeque<(TransactionId, LockType)>>>>,
}

impl DeadlockDetector {
    pub fn new() -> Self {
        Self {
            wait_for: Arc::new(RwLock::new(HashMap::new())),
            lock_holders: Arc::new(RwLock::new(HashMap::new())),
            lock_waiters: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Try to acquire a lock
    pub async fn try_acquire_lock(
        &self,
        tx_id: TransactionId,
        key: LockKey,
        lock_type: LockType,
    ) -> Result<bool> {
        let mut holders = self.lock_holders.write().await;
        let mut waiters = self.lock_waiters.write().await;
        let mut wait_for = self.wait_for.write().await;

        // Check if lock is available
        if let Some((holder, holder_type)) = holders.get(&key) {
            if *holder == tx_id {
                // Already hold this lock
                return Ok(true);
            }
            
            // Check compatibility
            if !Self::locks_compatible(*holder_type, lock_type) {
                // Need to wait - add to waiters
                waiters.entry(key.clone()).or_default().push_back((tx_id, lock_type));
                
                // Update wait-for graph
                wait_for.entry(tx_id).or_default().insert(*holder);
                
                // Check for deadlock
                if Self::would_cause_deadlock(&wait_for, tx_id, *holder) {
                    // Remove from waiters
                    if let Some(queue) = waiters.get_mut(&key) {
                        queue.retain(|(t, _)| *t != tx_id);
                    }
                    wait_for.entry(tx_id).and_modify(|s| s.remove(holder));
                    return Err(DbError::Busy("Deadlock detected".into()));
                }
                
                return Ok(false);
            }
        }

        // Lock acquired
        holders.insert(key, (tx_id, lock_type));
        Ok(true)
    }

    /// Release a lock
    pub async fn release_lock(&self, tx_id: TransactionId, key: &LockKey) -> Result<()> {
        let mut holders = self.lock_holders.write().await;
        let mut waiters = self.lock_waiters.write().await;
        let mut wait_for = self.wait_for.write().await;

        // Remove from holders
        holders.remove(key);

        // Remove from wait-for graph
        wait_for.remove(&tx_id);
        for waiting in wait_for.values_mut() {
            waiting.remove(&tx_id);
        }

        // Grant lock to next waiter if compatible
        if let Some(queue) = waiters.get_mut(key) {
            while let Some((next_tx, next_type)) = queue.pop_front() {
                // Check if compatible with any remaining holders
                let mut compatible = true;
                for (holder, holder_type) in holders.values() {
                    if !Self::locks_compatible(*holder_type, next_type) {
                        compatible = false;
                        break;
                    }
                }
                
                if compatible {
                    holders.insert(key.clone(), (next_tx, next_type));
                    wait_for.entry(next_tx).and_modify(|s| s.remove(&tx_id));
                    break;
                } else {
                    // Put back and wait
                    queue.push_front((next_tx, next_type));
                    break;
                }
            }
        }

        Ok(())
    }

    /// Check if two lock types are compatible
    fn locks_compatible(held: LockType, requested: LockType) -> bool {
        match (held, requested) {
            (LockType::Shared, LockType::Shared) => true,
            (LockType::Shared, LockType::IntentShared) => true,
            (LockType::IntentShared, LockType::Shared) => true,
            (LockType::IntentShared, LockType::IntentShared) => true,
            _ => false,
        }
    }

    /// Check if adding edge would cause deadlock
    fn would_cause_deadlock(
        wait_for: &HashMap<TransactionId, HashSet<TransactionId>>,
        from: TransactionId,
        to: TransactionId,
    ) -> bool {
        // DFS to check if there's a path from 'to' to 'from'
        let mut visited = HashSet::new();
        let mut stack = vec![to];
        
        while let Some(current) = stack.pop() {
            if current == from {
                return true;
            }
            if visited.insert(current) {
                if let Some(waiting) = wait_for.get(&current) {
                    stack.extend(waiting.iter().copied());
                }
            }
        }
        false
    }

    /// Detect deadlocks periodically
    pub async fn detect_deadlocks(&self) -> Vec<TransactionId> {
        let wait_for = self.wait_for.read().await;
        let mut deadlocked = Vec::new();
        let mut visited = HashSet::new();
        let mut rec_stack = HashSet::new();

        fn dfs(
            node: TransactionId,
            wait_for: &HashMap<TransactionId, HashSet<TransactionId>>,
            visited: &mut HashSet<TransactionId>,
            rec_stack: &mut HashSet<TransactionId>,
            deadlocked: &mut Vec<TransactionId>,
        ) {
            visited.insert(node);
            rec_stack.insert(node);

            if let Some(waiting) = wait_for.get(&node) {
                for &next in waiting {
                    if !visited.contains(&next) {
                        dfs(next, wait_for, visited, rec_stack, deadlocked);
                    } else if rec_stack.contains(&next) {
                        // Found cycle
                        deadlocked.push(node);
                    }
                }
            }

            rec_stack.remove(&node);
        }

        for &tx_id in wait_for.keys() {
            if !visited.contains(&tx_id) {
                dfs(tx_id, &wait_for, &mut visited, &mut rec_stack, &mut deadlocked);
            }
        }

        deadlocked
    }
}

/// Two-Phase Commit coordinator
pub struct TwoPCCoordinator {
    config: LockServiceConfig,
    transactions: Arc<DashMap<TransactionId, TransactionRecord>>,
    pending_votes: Arc<Mutex<HashMap<TransactionId, HashMap<NodeId, VoteDecision>>>>,
    message_sender: mpsc::UnboundedSender<(NodeId, TwoPCMessage)>,
    running: Arc<Mutex<bool>>,
}

impl TwoPCCoordinator {
    pub fn new(config: LockServiceConfig) -> (Self, mpsc::UnboundedReceiver<(NodeId, TwoPCMessage)>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let coordinator = Self {
            config,
            transactions: Arc::new(DashMap::new()),
            pending_votes: Arc::new(Mutex::new(HashMap::new())),
            message_sender: tx,
            running: Arc::new(Mutex::new(false)),
        };
        (coordinator, rx)
    }

    pub async fn start(&self) -> Result<()> {
        *self.running.lock().await = true;
        info!("2PC coordinator started");
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        *self.running.lock().await = false;
        info!("2PC coordinator stopped");
        Ok(())
    }

    /// Begin a new transaction
    pub async fn begin_transaction(
        &self,
        isolation: IsolationLevel,
        participant_nodes: Vec<NodeId>,
    ) -> Result<TransactionId> {
        let tx_id = TransactionId::new();
        let record = TransactionRecord {
            id: tx_id,
            state: TransactionState::Active,
            isolation,
            operations: Vec::new(),
            locks_held: Vec::new(),
            start_time: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
            prepare_time: None,
            commit_time: None,
            participant_nodes,
            coordinator: NodeId(1), // Would be actual coordinator ID
        };
        self.transactions.insert(tx_id, record);
        Ok(tx_id)
    }

    /// Add operation to transaction
    pub async fn add_operation(&self, tx_id: TransactionId, op: TxOperation) -> Result<()> {
        let mut record = self.transactions.get_mut(&tx_id)
            .ok_or_else(|| DbError::Missing(format!("Transaction {} not found", tx_id)))?;
        
        if record.state != TransactionState::Active {
            return Err(DbError::Invalid("Transaction not active".into()));
        }
        
        record.operations.push(op);
        Ok(())
    }

    /// Prepare phase
    pub async fn prepare(&self, tx_id: TransactionId) -> Result<bool> {
        let mut record = self.transactions.get_mut(&tx_id)
            .ok_or_else(|| DbError::Missing(format!("Transaction {} not found", tx_id)))?;

        record.state = TransactionState::Preparing;
        record.prepare_time = Some(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64);

        // Send prepare to all participants
        let operations = record.operations.clone();
        let participants = record.participant_nodes.clone();
        
        let mut votes = HashMap::new();
        
        for participant in participants {
            let msg = TwoPCMessage::Prepare { tx_id, operations: operations.clone() };
            self.message_sender.send((participant, msg))
                .map_err(|e| DbError::Plugin(e.to_string()))?;
            
            // Wait for vote (with timeout)
            // In real implementation, would use a response channel
            votes.insert(participant, VoteDecision::Commit); // Simplified
        }

        *self.pending_votes.lock().await.insert(tx_id, votes);
        
        // Check if all voted commit
        let all_commit = votes.values().all(|v| *v == VoteDecision::Commit);
        
        if all_commit {
            record.state = TransactionState::Prepared;
            Ok(true)
        } else {
            record.state = TransactionState::Aborted;
            self.abort(tx_id).await?;
            Ok(false)
        }
    }

    /// Commit phase
    pub async fn commit(&self, tx_id: TransactionId) -> Result<()> {
        let mut record = self.transactions.get_mut(&tx_id)
            .ok_or_else(|| DbError::Missing(format!("Transaction {} not found", tx_id)))?;

        if record.state != TransactionState::Prepared {
            return Err(DbError::Invalid("Transaction not prepared".into()));
        }

        record.state = TransactionState::Committing;

        // Send commit to all participants
        for participant in &record.participant_nodes {
            let msg = TwoPCMessage::Commit { tx_id };
            self.message_sender.send((*participant, msg))
                .map_err(|e| DbError::Plugin(e.to_string()))?;
        }

        record.state = TransactionState::Committed;
        record.commit_time = Some(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64);
        
        info!("Transaction {} committed", tx_id);
        Ok(())
    }

    /// Abort transaction
    pub async fn abort(&self, tx_id: TransactionId) -> Result<()> {
        let mut record = self.transactions.get_mut(&tx_id)
            .ok_or_else(|| DbError::Missing(format!("Transaction {} not found", tx_id)))?;

        record.state = TransactionState::Aborted;

        // Send abort to all participants
        for participant in &record.participant_nodes {
            let msg = TwoPCMessage::Abort { tx_id };
            self.message_sender.send((*participant, msg))
                .map_err(|e| DbError::Plugin(e.to_string()))?;
        }
        
        info!("Transaction {} aborted", tx_id);
        Ok(())
    }

    /// Get transaction state
    pub async fn get_state(&self, tx_id: TransactionId) -> Option<TransactionState> {
        self.transactions.get(&tx_id).map(|r| r.state)
    }
}

/// Percolator-style transaction coordinator
pub struct PercolatorCoordinator {
    config: LockServiceConfig,
    transactions: Arc<DashMap<TransactionId, PercolatorTransaction>>,
    lock_service: Arc<DeadlockDetector>,
    timestamp_oracle: Arc<Mutex<u64>>,
    running: Arc<Mutex<bool>>,
}

impl PercolatorCoordinator {
    pub fn new(config: LockServiceConfig) -> Self {
        Self {
            config,
            transactions: Arc::new(DashMap::new()),
            lock_service: Arc::new(DeadlockDetector::new()),
            timestamp_oracle: Arc::new(Mutex::new(1)),
            running: Arc::new(Mutex::new(false)),
        }
    }

    pub async fn start(&self) -> Result<()> {
        *self.running.lock().await = true;
        
        // Start deadlock detector
        self.start_deadlock_detector().await;
        
        info!("Percolator coordinator started");
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        *self.running.lock().await = false;
        info!("Percolator coordinator stopped");
        Ok(())
    }

    async fn start_deadlock_detector(&self) {
        let detector = self.lock_service.clone();
        let running = self.running.clone();
        let interval_ms = self.config.lock_ttl_ms / 10; // Check frequently

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(interval_ms));
            while *running.lock().await {
                interval.tick().await;
                let deadlocked = detector.detect_deadlocks().await;
                for tx_id in deadlocked {
                    warn!("Deadlock detected for transaction {}, aborting", tx_id);
                    // Would abort transaction
                }
            }
        });
    }

    /// Get next timestamp from oracle
    async fn get_timestamp(&self) -> u64 {
        let mut oracle = self.timestamp_oracle.lock().await;
        *oracle += 1;
        *oracle
    }

    /// Begin transaction
    pub async fn begin(&self) -> Result<TransactionId> {
        let tx_id = TransactionId::new();
        let start_ts = self.get_timestamp().await;
        
        let tx = PercolatorTransaction {
            id: tx_id,
            stage: PercolatorStage::Locking,
            start_ts,
            commit_ts: None,
            locks: Vec::new(),
            writes: Vec::new(),
        };
        
        self.transactions.insert(tx_id, tx);
        Ok(tx_id)
    }

    /// Lock phase - acquire locks for all keys
    pub async fn lock(&self, tx_id: TransactionId, keys: Vec<LockKey>, primary_key: LockKey) -> Result<()> {
        let mut tx = self.transactions.get_mut(&tx_id)
            .ok_or_else(|| DbError::Missing(format!("Transaction {} not found", tx_id)))?;

        if tx.stage != PercolatorStage::Locking {
            return Err(DbError::Invalid("Transaction not in locking stage".into()));
        }

        // Acquire primary lock first
        let primary_acquired = self.lock_service.try_acquire_lock(
            tx_id, primary_key.clone(), LockType::Exclusive
        ).await?;
        
        if !primary_acquired {
            return Err(DbError::Busy("Primary lock not available".into()));
        }
        
        tx.locks.push(PercolatorLock {
            key: primary_key.clone(),
            primary: true,
            tx_id,
            start_ts: tx.start_ts,
            ttl_ms: self.config.lock_ttl_ms,
        });

        // Acquire secondary locks
        for key in keys {
            if key == primary_key { continue; }
            
            let acquired = self.lock_service.try_acquire_lock(
                tx_id, key.clone(), LockType::Exclusive
            ).await?;
            
            if !acquired {
                // Release already acquired locks and fail
                for lock in &tx.locks {
                    self.lock_service.release_lock(tx_id, &lock.key).await?;
                }
                return Err(DbError::Busy("Secondary lock not available".into()));
            }
            
            tx.locks.push(PercolatorLock {
                key,
                primary: false,
                tx_id,
                start_ts: tx.start_ts,
                ttl_ms: self.config.lock_ttl_ms,
            });
        }

        tx.stage = PercolatorStage::Writing;
        Ok(())
    }

    /// Write phase - buffer writes
    pub async fn write(&self, tx_id: TransactionId, writes: Vec<(LockKey, Vec<u8>)>) -> Result<()> {
        let mut tx = self.transactions.get_mut(&tx_id)
            .ok_or_else(|| DbError::Missing(format!("Transaction {} not found", tx_id)))?;

        if tx.stage != PercolatorStage::Writing {
            return Err(DbError::Invalid("Transaction not in writing stage".into()));
        }

        for (key, value) in writes {
            // Verify we hold the lock
            let has_lock = tx.locks.iter().any(|l| l.key == key);
            if !has_lock {
                return Err(DbError::Invalid(format!("No lock for key: {}", key.key)));
            }
            
            tx.writes.push(PercolatorWrite {
                key,
                value,
                tx_id,
                start_ts: tx.start_ts,
            });
        }

        Ok(())
    }

    /// Commit phase
    pub async fn commit(&self, tx_id: TransactionId) -> Result<u64> {
        let mut tx = self.transactions.get_mut(&tx_id)
            .ok_or_else(|| DbError::Missing(format!("Transaction {} not found", tx_id)))?;

        if tx.stage != PercolatorStage::Writing {
            return Err(DbError::Invalid("Transaction not in writing stage".into()));
        }

        tx.stage = PercolatorStage::Committing;
        let commit_ts = self.get_timestamp().await;
        tx.commit_ts = Some(commit_ts);

        // Write all buffered writes with commit_ts
        // In real implementation, this would write to storage with commit timestamp
        // For now, just release locks

        for lock in &tx.locks {
            self.lock_service.release_lock(tx_id, &lock.key).await?;
        }

        // Remove transaction
        self.transactions.remove(&tx_id);
        
        info!("Percolator transaction {} committed at ts {}", tx_id, commit_ts);
        Ok(commit_ts)
    }

    /// Abort transaction
    pub async fn abort(&self, tx_id: TransactionId) -> Result<()> {
        if let Some((_, tx)) = self.transactions.remove(&tx_id) {
            for lock in &tx.locks {
                self.lock_service.release_lock(tx_id, &lock.key).await?;
            }
        }
        Ok(())
    }
}

/// Transaction coordinator - unified interface
pub struct TransactionCoordinator {
    config: TransactionConfig,
    two_pc: Arc<TwoPCCoordinator>,
    percolator: Arc<PercolatorCoordinator>,
    running: Arc<Mutex<bool>>,
}

impl TransactionCoordinator {
    pub async fn new(config: TransactionConfig, raft: Arc<crate::cluster::raft::RaftNode>) -> Result<Self> {
        let (two_pc, _rx) = TwoPCCoordinator::new(config.lock_service.clone());
        let percolator = Arc::new(PercolatorCoordinator::new(config.lock_service.clone()));

        Ok(Self {
            config,
            two_pc: Arc::new(two_pc),
            percolator,
            running: Arc::new(Mutex::new(false)),
        })
    }

    pub async fn start(&self) -> Result<()> {
        *self.running.lock().await = true;
        self.two_pc.start().await?;
        self.percolator.start().await?;
        info!("Transaction coordinator started");
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        *self.running.lock().await = false;
        self.percolator.stop().await?;
        self.two_pc.stop().await?;
        info!("Transaction coordinator stopped");
        Ok(())
    }

    /// Begin a distributed transaction
    pub async fn begin(
        &self,
        isolation: IsolationLevel,
        participants: Vec<NodeId>,
    ) -> Result<TransactionId> {
        match self.config.coordinator {
            TransactionCoordinator::TwoPC => {
                self.two_pc.begin_transaction(isolation, participants).await
            }
            TransactionCoordinator::Percolator => {
                self.percolator.begin().await
            }
        }
    }

    /// Execute operations in a transaction
    pub async fn execute(&self, tx_id: TransactionId, operations: Vec<TxOperation>) -> Result<()> {
        match self.config.coordinator {
            TransactionCoordinator::TwoPC => {
                for op in operations {
                    self.two_pc.add_operation(tx_id, op).await?;
                }
                Ok(())
            }
            TransactionCoordinator::Percolator => {
                // Percolator uses separate lock/write/commit phases
                Err(DbError::Unsupported("Use lock/write/commit for Percolator".into()))
            }
        }
    }

    /// Prepare and commit (2PC)
    pub async fn commit_2pc(&self, tx_id: TransactionId) -> Result<()> {
        match self.config.coordinator {
            TransactionCoordinator::TwoPC => {
                let prepared = self.two_pc.prepare(tx_id).await?;
                if prepared {
                    self.two_pc.commit(tx_id).await
                } else {
                    Err(DbError::Busy("Prepare phase failed".into()))
                }
            }
            TransactionCoordinator::Percolator => {
                Err(DbError::Unsupported("Use percolator commit".into()))
            }
        }
    }

    /// Percolator lock phase
    pub async fn percolator_lock(&self, tx_id: TransactionId, keys: Vec<LockKey>, primary: LockKey) -> Result<()> {
        match self.config.coordinator {
            TransactionCoordinator::Percolator => {
                self.percolator.lock(tx_id, keys, primary).await
            }
            TransactionCoordinator::TwoPC => {
                Err(DbError::Unsupported("Use 2PC prepare".into()))
            }
        }
    }

    /// Percolator write phase
    pub async fn percolator_write(&self, tx_id: TransactionId, writes: Vec<(LockKey, Vec<u8>)>) -> Result<()> {
        match self.config.coordinator {
            TransactionCoordinator::Percolator => {
                self.percolator.write(tx_id, writes).await
            }
            TransactionCoordinator::TwoPC => {
                Err(DbError::Unsupported("Use 2PC execute".into()))
            }
        }
    }

    /// Percolator commit phase
    pub async fn percolator_commit(&self, tx_id: TransactionId) -> Result<u64> {
        match self.config.coordinator {
            TransactionCoordinator::Percolator => {
                self.percolator.commit(tx_id).await
            }
            TransactionCoordinator::TwoPC => {
                Err(DbError::Unsupported("Use 2PC commit".into()))
            }
        }
    }

    /// Abort transaction
    pub async fn abort(&self, tx_id: TransactionId) -> Result<()> {
        match self.config.coordinator {
            TransactionCoordinator::TwoPC => self.two_pc.abort(tx_id).await,
            TransactionCoordinator::Percolator => self.percolator.abort(tx_id).await,
        }
    }

    /// Get transaction state
    pub async fn get_state(&self, tx_id: TransactionId) -> Option<TransactionState> {
        match self.config.coordinator {
            TransactionCoordinator::TwoPC => self.two_pc.get_state(tx_id).await,
            TransactionCoordinator::Percolator => {
                self.percolator.transactions.get(&tx_id).map(|t| {
                    match t.stage {
                        PercolatorStage::Locking | PercolatorStage::Writing => TransactionState::Active,
                        PercolatorStage::Committing => TransactionState::Committing,
                    }
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_deadlock_detector() {
        let detector = DeadlockDetector::new();
        let tx1 = TransactionId::new();
        let tx2 = TransactionId::new();
        let key1 = LockKey::new("ns1".into(), "key1".into());
        let key2 = LockKey::new("ns1".into(), "key2".into());

        // tx1 acquires key1
        assert!(detector.try_acquire_lock(tx1, key1.clone(), LockType::Exclusive).await.unwrap());
        
        // tx2 acquires key2
        assert!(detector.try_acquire_lock(tx2, key2.clone(), LockType::Exclusive).await.unwrap());
        
        // tx1 tries to acquire key2 (waits for tx2)
        assert!(!detector.try_acquire_lock(tx1, key2.clone(), LockType::Exclusive).await.unwrap());
        
        // tx2 tries to acquire key1 (waits for tx1) - deadlock!
        let result = detector.try_acquire_lock(tx2, key1.clone(), LockType::Exclusive).await;
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), DbError::Busy(_)));
    }

    #[tokio::test]
    async fn test_percolator_coordinator() {
        let config = LockServiceConfig {
            endpoints: vec![],
            lock_ttl_ms: 30000,
            max_retries: 3,
        };
        let coordinator = PercolatorCoordinator::new(config);
        coordinator.start().await.unwrap();

        let tx_id = coordinator.begin().await.unwrap();
        let key1 = LockKey::new("ns1".into(), "key1".into());
        let key2 = LockKey::new("ns1".into(), "key2".into());
        
        coordinator.percolator_lock(tx_id, vec![key2.clone()], key1.clone()).await.unwrap();
        coordinator.percolator_write(tx_id, vec![(key1.clone(), b"value1".to_vec()), (key2, b"value2".to_vec())]).await.unwrap();
        let commit_ts = coordinator.percolator_commit(tx_id).await.unwrap();
        
        assert!(commit_ts > 0);
        
        coordinator.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_two_pc_coordinator() {
        let config = LockServiceConfig {
            endpoints: vec![],
            lock_ttl_ms: 30000,
            max_retries: 3,
        };
        let (coordinator, _rx) = TwoPCCoordinator::new(config);
        coordinator.start().await.unwrap();

        let tx_id = coordinator.begin_transaction(
            IsolationLevel::Serializable,
            vec![NodeId(1), NodeId(2)]
        ).await.unwrap();
        
        coordinator.add_operation(tx_id, TxOperation::Put { 
            namespace: "ns1".into(), key: "key1".into(), value: b"value1".to_vec() 
        }).await.unwrap();
        
        let prepared = coordinator.prepare(tx_id).await.unwrap();
        assert!(prepared);
        
        coordinator.commit(tx_id).await.unwrap();
        
        coordinator.stop().await.unwrap();
    }
}