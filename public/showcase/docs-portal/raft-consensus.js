/**
 * DocsPortalRaftCluster
 *
 * Simulated multi-node Raft consensus & leader election engine for Docs Portal.
 * Models Follower, Candidate, Leader, and Dead node states, randomized heartbeat
 * election timeouts, RequestVote / AppendEntries RPC exchanges, network
 * partitions, and majority-quorum log replication commit cycles.
 *
 * The engine class is pure and DOM-free so it runs directly under `node --test`.
 * The browser UI controller attaches automatically only when `document` exists.
 */

export const RAFT_NODE_STATES = Object.freeze({
  FOLLOWER: 'Follower',
  CANDIDATE: 'Candidate',
  LEADER: 'Leader',
  DEAD: 'Dead'
});

const DEFAULT_ELECTION_TIMEOUT_MIN = 150;
const DEFAULT_ELECTION_TIMEOUT_MAX = 300;
const DEFAULT_HEARTBEAT_INTERVAL = 50;
const MAX_EVENT_LOG_ENTRIES = 60;
const MAX_PACKET_LOG_ENTRIES = 24;

/**
 * Multi-node Raft consensus state machine.
 */
export class DocsPortalRaftCluster {
  /**
   * @param {number|object} [nodeCountOrOptions=5] Number of nodes (e.g. 3 or 5) or options object.
   * @param {object} [options]
   * @param {number} [options.nodeCount=5]
   * @param {number} [options.initialTerm=0]
   * @param {number} [options.electionTimeoutMin=150]
   * @param {number} [options.electionTimeoutMax=300]
   * @param {number} [options.heartbeatInterval=50]
   * @param {Function} [options.random=Math.random]
   */
  constructor(nodeCountOrOptions = 5, options = {}) {
    let resolvedCount = 5;
    let resolvedOptions = options;

    if (typeof nodeCountOrOptions === 'object' && nodeCountOrOptions !== null) {
      resolvedOptions = nodeCountOrOptions;
      resolvedCount = resolvedOptions.nodeCount ?? 5;
    } else if (nodeCountOrOptions !== undefined) {
      resolvedCount = nodeCountOrOptions;
    }

    if (!Number.isInteger(resolvedCount) || resolvedCount < 1) {
      throw new RangeError('nodeCount must be a positive integer');
    }

    const timeoutMin = resolvedOptions.electionTimeoutMin ?? DEFAULT_ELECTION_TIMEOUT_MIN;
    const timeoutMax = resolvedOptions.electionTimeoutMax ?? DEFAULT_ELECTION_TIMEOUT_MAX;

    if (typeof timeoutMin !== 'number' || typeof timeoutMax !== 'number' || timeoutMin <= 0 || timeoutMin > timeoutMax) {
      throw new RangeError('Invalid election timeout bounds');
    }

    this.nodeCount = resolvedCount;
    this.initialTerm = resolvedOptions.initialTerm ?? 0;
    this.currentTerm = this.initialTerm;
    this.leaderId = null;
    this.votedFor = null;
    this.commitIndex = 0;
    this.logs = [];
    this.partitionedNodes = new Set();
    this.eventLog = [];
    this.packetLog = [];
    this.packetSeq = 0;

    this.electionTimeoutMin = timeoutMin;
    this.electionTimeoutMax = timeoutMax;
    this.heartbeatInterval = resolvedOptions.heartbeatInterval ?? DEFAULT_HEARTBEAT_INTERVAL;
    this.random = typeof resolvedOptions.random === 'function' ? resolvedOptions.random : Math.random;

    this.nodes = [];
    this.initNodes(this.nodeCount);
  }

  /**
   * Initialize or resize the cluster node ring.
   * @param {number} count
   * @returns {Array<object>}
   */
  initNodes(count) {
    if (!Number.isInteger(count) || count < 1) {
      throw new RangeError('nodeCount must be a positive integer');
    }

    this.nodeCount = count;
    this.currentTerm = this.initialTerm;
    this.leaderId = null;
    this.votedFor = null;
    this.commitIndex = 0;
    this.logs = [];
    this.partitionedNodes.clear();
    this.eventLog = [];
    this.packetLog = [];

    this.nodes = Array.from({ length: count }, (_, idx) => ({
      id: `node-${idx + 1}`,
      label: `Node ${idx + 1}`,
      state: RAFT_NODE_STATES.FOLLOWER,
      currentTerm: this.currentTerm,
      votedFor: null,
      log: [],
      commitIndex: 0,
      isAlive: true,
      isPartitioned: false,
      electionTimeout: this.getRandomizedTimeout(),
      elapsedSinceHeartbeat: 0,
      votesReceived: 0
    }));

    this.recordEvent('system', `Initialized ${count}-node Raft cluster at Term ${this.currentTerm}.`);
    return this.nodes;
  }

  /**
   * Reset cluster back to initial clean state.
   * @param {number} [nodeCount=this.nodeCount]
   * @returns {Array<object>}
   */
  reset(nodeCount = this.nodeCount) {
    return this.initNodes(nodeCount);
  }

  /**
   * Calculate strict majority quorum required for elections and commits.
   * @returns {number}
   */
  getQuorumSize() {
    return Math.floor(this.nodeCount / 2) + 1;
  }

  /**
   * Draw a randomized election timeout in ms to avoid repeated split votes.
   * @returns {number}
   */
  getRandomizedTimeout() {
    const span = this.electionTimeoutMax - this.electionTimeoutMin;
    return this.electionTimeoutMin + Math.floor(this.random() * (span + 1));
  }

  /**
   * Lookup a node by ID.
   * @param {string} nodeId
   * @returns {object|null}
   */
  getNode(nodeId) {
    return this.nodes.find((node) => node.id === nodeId) || null;
  }

  /**
   * Determine if two nodes are both alive and in the same network partition.
   * @param {object} source
   * @param {object} target
   * @returns {boolean}
   */
  canCommunicate(source, target) {
    if (!source || !target || !source.isAlive || !target.isAlive) {
      return false;
    }
    return source.isPartitioned === target.isPartitioned;
  }

  /**
   * Reset a node's randomized election timeout counter.
   * @param {object} node
   */
  resetElectionTimer(node) {
    node.elapsedSinceHeartbeat = 0;
    node.electionTimeout = this.getRandomizedTimeout();
  }

  /**
   * Append a structured entry to the cluster event log.
   * @param {string} kind
   * @param {string} message
   */
  recordEvent(kind, message) {
    this.eventLog.unshift({
      id: `${Date.now()}-${this.eventLog.length}`,
      kind,
      term: this.currentTerm,
      message
    });
    if (this.eventLog.length > MAX_EVENT_LOG_ENTRIES) {
      this.eventLog.length = MAX_EVENT_LOG_ENTRIES;
    }
  }

  /**
   * Record an RPC packet exchange for animation and inspection.
   * @param {object} packet
   * @returns {object}
   */
  recordPacket(packet) {
    const entry = {
      id: ++this.packetSeq,
      term: this.currentTerm,
      ...packet
    };
    this.packetLog.unshift(entry);
    if (this.packetLog.length > MAX_PACKET_LOG_ENTRIES) {
      this.packetLog.length = MAX_PACKET_LOG_ENTRIES;
    }
    return entry;
  }

  /**
   * Return the last log term and index for Raft log up-to-date comparison.
   * @param {object} node
   * @returns {{ lastTerm: number, lastIndex: number }}
   */
  getLastLogMeta(node) {
    if (node.log.length === 0) {
      return { lastTerm: 0, lastIndex: 0 };
    }
    const lastEntry = node.log[node.log.length - 1];
    return { lastTerm: lastEntry.term, lastIndex: lastEntry.index };
  }

  /**
   * Check whether a candidate's log is at least as up-to-date as a voter's log.
   * @param {object} candidate
   * @param {object} voter
   * @returns {boolean}
   */
  isCandidateLogUpToDate(candidate, voter) {
    const candMeta = this.getLastLogMeta(candidate);
    const voterMeta = this.getLastLogMeta(voter);
    if (candMeta.lastTerm !== voterMeta.lastTerm) {
      return candMeta.lastTerm > voterMeta.lastTerm;
    }
    return candMeta.lastIndex >= voterMeta.lastIndex;
  }

  /**
   * Synchronize a follower's log entries with the leader's log.
   * @param {object} leader
   * @param {object} follower
   */
  syncFollowerLog(leader, follower) {
    follower.log = leader.log.map((entry) => ({ ...entry }));
    follower.commitIndex = Math.min(leader.commitIndex, follower.log.length);
    for (let i = 0; i < follower.commitIndex; i++) {
      follower.log[i].committed = true;
    }
  }

  /**
   * Start a leader election for the given node.
   * Models Candidate transition, term increment, RequestVote RPC exchange,
   * majority quorum checking, and split vote fallback to Follower.
   *
   * @param {string} nodeId
   * @param {object} [options]
   * @param {Array<string>|Set<string>} [options.denyVoters] Nodes simulating competing votes / denial.
   * @param {boolean} [options.simulateSplitVote=false] Automatically simulate a split vote across peers.
   * @returns {object} Election outcome summary.
   */
  startElection(nodeId, options = {}) {
    const candidate = this.getNode(nodeId);
    const quorum = this.getQuorumSize();

    if (!candidate) {
      return {
        success: false,
        reason: `Unknown node: ${nodeId}`,
        nodeId,
        leaderId: this.leaderId,
        term: this.currentTerm,
        votes: 0,
        quorum,
        grantedVoters: [],
        deniedVoters: [],
        unreachableVoters: [],
        packets: []
      };
    }

    if (!candidate.isAlive) {
      return {
        success: false,
        reason: `Node ${nodeId} is offline and cannot start an election`,
        nodeId,
        leaderId: this.leaderId,
        term: this.currentTerm,
        votes: 0,
        quorum,
        grantedVoters: [],
        deniedVoters: [],
        unreachableVoters: [],
        packets: []
      };
    }

    const nextTerm = Math.max(this.currentTerm, candidate.currentTerm) + 1;
    candidate.currentTerm = nextTerm;
    candidate.state = RAFT_NODE_STATES.CANDIDATE;
    candidate.votedFor = candidate.id;
    candidate.votesReceived = 1;
    this.resetElectionTimer(candidate);

    this.currentTerm = nextTerm;
    this.votedFor = candidate.id;
    if (this.leaderId === candidate.id) {
      this.leaderId = null;
    }

    const denySet = new Set(options.denyVoters || []);
    if (options.simulateSplitVote) {
      const reachableAlivePeers = this.nodes.filter(
        (peer) => peer.id !== candidate.id && this.canCommunicate(candidate, peer)
      );
      const maxAllowablePeerGrants = Math.max(0, quorum - 2);
      reachableAlivePeers.slice(maxAllowablePeerGrants).forEach((peer) => {
        denySet.add(peer.id);
      });
    }

    const grantedVoters = [candidate.id];
    const deniedVoters = [];
    const unreachableVoters = [];
    const roundPackets = [];
    let discoveredHigherTerm = false;

    this.recordEvent('election', `${candidate.label} started election for Term ${nextTerm}.`);

    for (const peer of this.nodes) {
      if (peer.id === candidate.id) continue;

      if (!this.canCommunicate(candidate, peer)) {
        unreachableVoters.push(peer.id);
        roundPackets.push(
          this.recordPacket({
            type: 'RequestVote',
            from: candidate.id,
            to: peer.id,
            term: nextTerm,
            delivered: false,
            granted: false
          })
        );
        continue;
      }

      const reqPacket = this.recordPacket({
        type: 'RequestVote',
        from: candidate.id,
        to: peer.id,
        term: nextTerm,
        delivered: true
      });
      roundPackets.push(reqPacket);

      if (peer.currentTerm > candidate.currentTerm) {
        discoveredHigherTerm = true;
        candidate.currentTerm = peer.currentTerm;
        candidate.state = RAFT_NODE_STATES.FOLLOWER;
        candidate.votedFor = null;
        this.currentTerm = Math.max(this.currentTerm, peer.currentTerm);
        deniedVoters.push(peer.id);
        roundPackets.push(
          this.recordPacket({
            type: 'VoteDenied',
            from: peer.id,
            to: candidate.id,
            term: peer.currentTerm,
            delivered: true,
            granted: false
          })
        );
        break;
      }

      if (peer.currentTerm < nextTerm) {
        peer.currentTerm = nextTerm;
        peer.votedFor = null;
        if (peer.state === RAFT_NODE_STATES.LEADER || peer.state === RAFT_NODE_STATES.CANDIDATE) {
          peer.state = RAFT_NODE_STATES.FOLLOWER;
          if (this.leaderId === peer.id) {
            this.leaderId = null;
          }
        }
      }

      const canVote =
        !denySet.has(peer.id) &&
        (peer.votedFor === null || peer.votedFor === candidate.id) &&
        this.isCandidateLogUpToDate(candidate, peer);

      if (canVote) {
        peer.votedFor = candidate.id;
        peer.state = RAFT_NODE_STATES.FOLLOWER;
        this.resetElectionTimer(peer);
        grantedVoters.push(peer.id);
        candidate.votesReceived += 1;
        roundPackets.push(
          this.recordPacket({
            type: 'VoteGranted',
            from: peer.id,
            to: candidate.id,
            term: nextTerm,
            delivered: true,
            granted: true
          })
        );
      } else {
        deniedVoters.push(peer.id);
        roundPackets.push(
          this.recordPacket({
            type: 'VoteDenied',
            from: peer.id,
            to: candidate.id,
            term: nextTerm,
            delivered: true,
            granted: false
          })
        );
      }
    }

    const votes = grantedVoters.length;

    if (!discoveredHigherTerm && votes >= quorum) {
      candidate.state = RAFT_NODE_STATES.LEADER;
      candidate.votesReceived = votes;
      this.leaderId = candidate.id;

      for (const peer of this.nodes) {
        if (peer.id !== candidate.id && this.canCommunicate(candidate, peer) && peer.state === RAFT_NODE_STATES.LEADER) {
          peer.state = RAFT_NODE_STATES.FOLLOWER;
        }
      }

      this.recordEvent(
        'leader',
        `${candidate.label} won Term ${nextTerm} with ${votes}/${this.nodeCount} votes (quorum ${quorum}).`
      );

      return {
        success: true,
        leaderId: candidate.id,
        term: candidate.currentTerm,
        votes,
        quorum,
        grantedVoters,
        deniedVoters,
        unreachableVoters,
        packets: roundPackets
      };
    }

    candidate.state = RAFT_NODE_STATES.FOLLOWER;
    candidate.votesReceived = votes;

    if (!discoveredHigherTerm) {
      const currentLeader = this.leaderId ? this.getNode(this.leaderId) : null;
      if (!currentLeader || !currentLeader.isAlive || currentLeader.currentTerm < nextTerm) {
        this.leaderId = null;
      }
    }

    const reason = discoveredHigherTerm
      ? 'Discovered higher term during RequestVote'
      : deniedVoters.length > 0
        ? `Split vote — received ${votes}/${quorum} required votes`
        : `Insufficient quorum — received ${votes}/${quorum} required votes`;

    this.recordEvent('split-vote', `${candidate.label} failed Term ${nextTerm} election: ${reason}.`);

    return {
      success: false,
      reason,
      leaderId: this.leaderId,
      term: candidate.currentTerm,
      votes,
      quorum,
      grantedVoters,
      deniedVoters,
      unreachableVoters,
      packets: roundPackets
    };
  }

  /**
   * Broadcast AppendEntries heartbeat RPCs from the active leader to followers.
   * Resets follower election timers and synchronizes committed log state.
   *
   * @returns {object} Heartbeat dispatch result.
   */
  sendHeartbeats() {
    const quorum = this.getQuorumSize();
    const leader = this.leaderId ? this.getNode(this.leaderId) : null;

    if (!leader || !leader.isAlive || leader.state !== RAFT_NODE_STATES.LEADER) {
      return {
        success: false,
        reason: 'No active leader elected',
        leaderId: null,
        term: this.currentTerm,
        acknowledgedNodes: 0,
        followerAcks: 0,
        hasQuorum: false,
        quorum,
        packets: []
      };
    }

    let acknowledgedNodes = 1;
    let followerAcks = 0;
    const roundPackets = [];

    for (const peer of this.nodes) {
      if (peer.id === leader.id) continue;

      if (!this.canCommunicate(leader, peer)) {
        roundPackets.push(
          this.recordPacket({
            type: 'Heartbeat',
            from: leader.id,
            to: peer.id,
            term: leader.currentTerm,
            delivered: false
          })
        );
        continue;
      }

      if (peer.currentTerm > leader.currentTerm) {
        leader.state = RAFT_NODE_STATES.FOLLOWER;
        leader.currentTerm = peer.currentTerm;
        leader.votedFor = null;
        this.leaderId = null;
        this.currentTerm = Math.max(this.currentTerm, peer.currentTerm);
        this.recordEvent(
          'step-down',
          `${leader.label} stepped down after seeing higher Term ${peer.currentTerm} from ${peer.label}.`
        );
        return {
          success: false,
          reason: `Leader stepped down to Follower (higher Term ${peer.currentTerm})`,
          leaderId: null,
          term: leader.currentTerm,
          acknowledgedNodes,
          followerAcks,
          hasQuorum: false,
          quorum,
          packets: roundPackets
        };
      }

      peer.currentTerm = leader.currentTerm;
      peer.state = RAFT_NODE_STATES.FOLLOWER;
      this.resetElectionTimer(peer);
      this.syncFollowerLog(leader, peer);

      acknowledgedNodes += 1;
      followerAcks += 1;

      roundPackets.push(
        this.recordPacket({
          type: 'Heartbeat',
          from: leader.id,
          to: peer.id,
          term: leader.currentTerm,
          delivered: true
        })
      );
      roundPackets.push(
        this.recordPacket({
          type: 'HeartbeatAck',
          from: peer.id,
          to: leader.id,
          term: leader.currentTerm,
          delivered: true
        })
      );
    }

    const hasQuorum = acknowledgedNodes >= quorum;
    this.recordEvent(
      'heartbeat',
      `${leader.label} sent AppendEntries heartbeat (${acknowledgedNodes}/${this.nodeCount} acks, Term ${leader.currentTerm}).`
    );

    return {
      success: true,
      hasQuorum,
      leaderId: leader.id,
      term: leader.currentTerm,
      acknowledgedNodes,
      followerAcks,
      quorum,
      packets: roundPackets
    };
  }

  /**
   * Append a client command to the leader log and replicate across followers.
   * Advances commitIndex only when a strict majority quorum acknowledges.
   *
   * @param {string} command
   * @returns {object} Log replication result.
   */
  replicateLog(command) {
    const quorum = this.getQuorumSize();

    if (typeof command !== 'string' || command.trim().length === 0) {
      return {
        success: false,
        committed: false,
        reason: 'Command must be a non-empty string',
        acks: 0,
        quorum,
        commitIndex: this.commitIndex,
        packets: []
      };
    }

    const leader = this.leaderId ? this.getNode(this.leaderId) : null;
    if (!leader || !leader.isAlive || leader.state !== RAFT_NODE_STATES.LEADER) {
      return {
        success: false,
        committed: false,
        reason: 'No active leader available to accept log entry',
        acks: 0,
        quorum,
        commitIndex: this.commitIndex,
        packets: []
      };
    }

    const entry = {
      index: leader.log.length + 1,
      term: leader.currentTerm,
      command: command.trim(),
      committed: false,
      acks: 1,
      replicatedTo: [leader.id]
    };

    leader.log.push({ ...entry });

    let acks = 1;
    const ackNodes = [leader.id];
    const roundPackets = [];

    for (const peer of this.nodes) {
      if (peer.id === leader.id) continue;

      if (!this.canCommunicate(leader, peer)) {
        roundPackets.push(
          this.recordPacket({
            type: 'AppendEntries',
            from: leader.id,
            to: peer.id,
            term: leader.currentTerm,
            delivered: false
          })
        );
        continue;
      }

      if (peer.currentTerm > leader.currentTerm) {
        leader.state = RAFT_NODE_STATES.FOLLOWER;
        leader.currentTerm = peer.currentTerm;
        leader.votedFor = null;
        this.leaderId = null;
        this.currentTerm = Math.max(this.currentTerm, peer.currentTerm);
        this.logs = leader.log.map((item) => ({ ...item }));
        return {
          success: false,
          committed: false,
          reason: `Leader stepped down to Follower (higher Term ${peer.currentTerm})`,
          entry: { ...entry },
          acks,
          quorum,
          commitIndex: this.commitIndex,
          packets: roundPackets
        };
      }

      peer.currentTerm = leader.currentTerm;
      peer.state = RAFT_NODE_STATES.FOLLOWER;
      this.resetElectionTimer(peer);
      this.syncFollowerLog(leader, peer);

      acks += 1;
      ackNodes.push(peer.id);

      roundPackets.push(
        this.recordPacket({
          type: 'AppendEntries',
          from: leader.id,
          to: peer.id,
          term: leader.currentTerm,
          delivered: true
        })
      );
      roundPackets.push(
        this.recordPacket({
          type: 'LogAck',
          from: peer.id,
          to: leader.id,
          term: leader.currentTerm,
          delivered: true
        })
      );
    }

    const committed = acks >= quorum;
    const leaderEntry = leader.log[leader.log.length - 1];
    leaderEntry.acks = acks;
    leaderEntry.replicatedTo = ackNodes;

    if (committed) {
      for (const item of leader.log) {
        item.committed = true;
      }
      leader.commitIndex = leaderEntry.index;
      this.commitIndex = leader.commitIndex;

      for (const peer of this.nodes) {
        if (peer.id !== leader.id && this.canCommunicate(leader, peer)) {
          this.syncFollowerLog(leader, peer);
        }
      }

      this.logs = leader.log.map((item) => ({ ...item }));
      this.recordEvent(
        'commit',
        `Committed log #${leaderEntry.index} "${leaderEntry.command}" (${acks}/${this.nodeCount} acks).`
      );

      return {
        success: true,
        committed: true,
        entry: { ...leaderEntry },
        acks,
        quorum,
        commitIndex: this.commitIndex,
        packets: roundPackets
      };
    }

    this.logs = leader.log.map((item) => ({ ...item }));
    this.recordEvent(
      'uncommitted',
      `Log #${leaderEntry.index} "${leaderEntry.command}" uncommitted (${acks}/${quorum} acks needed).`
    );

    return {
      success: false,
      committed: false,
      reason: `Replication failed to reach majority quorum (${acks}/${quorum} acks)`,
      entry: { ...leaderEntry },
      acks,
      quorum,
      commitIndex: this.commitIndex,
      packets: roundPackets
    };
  }

  /**
   * Simulate node crash (default) or recovery.
   * When the active leader fails, clears leaderId so followers must elect a replacement.
   *
   * @param {string} nodeId
   * @param {boolean} [recover=false] Pass true to bring a failed node back online.
   * @returns {object}
   */
  handleNodeFailure(nodeId, recover = false) {
    const node = this.getNode(nodeId);
    if (!node) {
      return {
        success: false,
        reason: `Unknown node: ${nodeId}`
      };
    }

    if (recover) {
      node.isAlive = true;
      node.state = RAFT_NODE_STATES.FOLLOWER;
      node.votedFor = null;
      node.currentTerm = Math.max(node.currentTerm, this.currentTerm);
      this.resetElectionTimer(node);
      this.recordEvent('recover', `${node.label} recovered and rejoined as Follower.`);
      return {
        success: true,
        nodeId: node.id,
        isAlive: true,
        state: node.state,
        wasLeader: false,
        leaderId: this.leaderId
      };
    }

    const wasLeader = node.state === RAFT_NODE_STATES.LEADER || this.leaderId === node.id;
    node.isAlive = false;
    node.state = RAFT_NODE_STATES.DEAD;
    node.votedFor = null;
    node.votesReceived = 0;

    if (this.leaderId === node.id) {
      this.leaderId = null;
    }

    this.recordEvent(
      'failure',
      wasLeader
        ? `Leader ${node.label} crashed! Cluster requires a new election.`
        : `${node.label} went offline.`
    );

    return {
      success: true,
      nodeId: node.id,
      isAlive: false,
      state: node.state,
      wasLeader,
      leaderId: this.leaderId
    };
  }

  /**
   * Convenience method to bring a failed node back online.
   * @param {string} nodeId
   * @returns {object}
   */
  recoverNode(nodeId) {
    return this.handleNodeFailure(nodeId, true);
  }

  /**
   * Toggle or clear a network partition isolating a subset of nodes.
   * @param {Array<string>} [nodeIds]
   * @returns {{ active: boolean, partitionedNodes: Array<string> }}
   */
  togglePartition(nodeIds) {
    if (!nodeIds || nodeIds.length === 0) {
      if (this.partitionedNodes.size > 0) {
        return this.healPartition();
      }
      const defaultMinority = this.nodeCount >= 5 ? ['node-4', 'node-5'] : [this.nodes[this.nodes.length - 1].id];
      nodeIds = defaultMinority;
    }

    const targetSet = new Set(nodeIds);
    const sameSet =
      targetSet.size === this.partitionedNodes.size &&
      [...targetSet].every((id) => this.partitionedNodes.has(id));

    if (sameSet && this.partitionedNodes.size > 0) {
      return this.healPartition();
    }

    this.partitionedNodes.clear();
    for (const node of this.nodes) {
      const isolated = targetSet.has(node.id);
      node.isPartitioned = isolated;
      if (isolated) {
        this.partitionedNodes.add(node.id);
      }
    }

    const list = [...this.partitionedNodes];
    this.recordEvent('partition', `Network partition active: isolated [${list.join(', ')}].`);
    return { active: list.length > 0, partitionedNodes: list };
  }

  /**
   * Heal any active network partition.
   * @returns {{ active: boolean, partitionedNodes: Array<string> }}
   */
  healPartition() {
    this.partitionedNodes.clear();
    for (const node of this.nodes) {
      node.isPartitioned = false;
    }
    this.recordEvent('heal', 'Network partition healed: all live nodes can communicate.');
    return { active: false, partitionedNodes: [] };
  }

  /**
   * Advance follower election timers by `elapsedMs` and trigger elections
   * for any alive follower whose randomized timeout expires.
   *
   * @param {number} [elapsedMs=50]
   * @returns {{ triggeredElections: Array<object>, leaderId: string|null, term: number }}
   */
  tickTimers(elapsedMs = this.heartbeatInterval) {
    const triggeredElections = [];
    for (const node of this.nodes) {
      if (!node.isAlive || node.state !== RAFT_NODE_STATES.FOLLOWER) continue;
      node.elapsedSinceHeartbeat += elapsedMs;
      if (node.elapsedSinceHeartbeat >= node.electionTimeout) {
        const result = this.startElection(node.id);
        triggeredElections.push({ nodeId: node.id, ...result });
        if (result.success) {
          break;
        }
      }
    }
    return {
      triggeredElections,
      leaderId: this.leaderId,
      term: this.currentTerm
    };
  }
}

/* ============================================================================
 * Interactive Browser UI Controller (guarded for Node.js test isolation)
 * ============================================================================ */

function initRaftConsensusUI() {
  const clusterSizeSelect = document.getElementById('clusterSizeSelect');
  const startElectionBtn = document.getElementById('startElectionBtn');
  const sendHeartbeatBtn = document.getElementById('sendHeartbeatBtn');
  const splitVoteBtn = document.getElementById('splitVoteBtn');
  const killNodeBtn = document.getElementById('killNodeBtn');
  const targetNodeSelect = document.getElementById('targetNodeSelect');
  const partitionToggleBtn = document.getElementById('partitionToggleBtn');
  const autoSimBtn = document.getElementById('autoSimBtn');
  const resetClusterBtn = document.getElementById('resetClusterBtn');

  const logForm = document.getElementById('logReplicationForm');
  const commandInput = document.getElementById('logCommandInput');
  const presetButtons = document.querySelectorAll('[data-preset-cmd]');

  const termCounterEl = document.getElementById('termCounter');
  const leaderBadgeEl = document.getElementById('leaderDisplay');
  const quorumBadgeEl = document.getElementById('quorumDisplay');
  const commitIndexEl = document.getElementById('commitIndexDisplay');
  const statusBannerEl = document.getElementById('statusBanner');

  const diagramEl = document.getElementById('clusterDiagram');
  const nodeRingEl = document.getElementById('nodeRing');
  const svgLinksEl = document.getElementById('clusterLinksSvg');
  const packetLayerEl = document.getElementById('packetLayer');
  const logEntriesBodyEl = document.getElementById('logEntriesBody');
  const eventStreamEl = document.getElementById('eventStream');

  if (!nodeRingEl || !diagramEl) return;

  const cluster = new DocsPortalRaftCluster(5);
  let autoSimTimer = null;

  function setStatus(message, tone = 'info') {
    if (!statusBannerEl) return;
    statusBannerEl.textContent = message;
    statusBannerEl.dataset.tone = tone;
  }

  function getNodeCoordinates(count) {
    const cx = 50;
    const cy = 50;
    const radius = count === 3 ? 33 : 36;
    return Array.from({ length: count }, (_, idx) => {
      const angleDeg = -90 + (360 / count) * idx;
      const rad = (angleDeg * Math.PI) / 180;
      return {
        x: cx + radius * Math.cos(rad),
        y: cy + radius * Math.sin(rad)
      };
    });
  }

  function syncTargetNodeSelect() {
    if (!targetNodeSelect) return;
    const prev = targetNodeSelect.value;
    targetNodeSelect.innerHTML = '';
    for (const node of cluster.nodes) {
      const opt = document.createElement('option');
      opt.value = node.id;
      opt.textContent = `${node.label} (${node.state})`;
      targetNodeSelect.appendChild(opt);
    }
    if (cluster.getNode(prev)) {
      targetNodeSelect.value = prev;
    } else if (cluster.leaderId) {
      targetNodeSelect.value = cluster.leaderId;
    }
    updateKillButtonLabel();
  }

  function updateKillButtonLabel() {
    if (!killNodeBtn || !targetNodeSelect) return;
    const target = cluster.getNode(targetNodeSelect.value);
    if (target && !target.isAlive) {
      killNodeBtn.textContent = `Revive ${target.label}`;
      killNodeBtn.dataset.mode = 'revive';
    } else {
      killNodeBtn.textContent = target ? `Kill ${target.label}` : 'Kill Node';
      killNodeBtn.dataset.mode = 'kill';
    }
  }

  function renderMetrics() {
    if (termCounterEl) termCounterEl.textContent = String(cluster.currentTerm);
    if (leaderBadgeEl) leaderBadgeEl.textContent = cluster.leaderId ? cluster.getNode(cluster.leaderId)?.label || cluster.leaderId : 'None';
    if (quorumBadgeEl) quorumBadgeEl.textContent = `${cluster.getQuorumSize()} / ${cluster.nodeCount}`;
    if (commitIndexEl) commitIndexEl.textContent = String(cluster.commitIndex);

    if (partitionToggleBtn) {
      const active = cluster.partitionedNodes.size > 0;
      partitionToggleBtn.setAttribute('aria-pressed', String(active));
      partitionToggleBtn.textContent = active ? 'Heal Partition' : 'Partition Network';
      partitionToggleBtn.classList.toggle('is-active', active);
    }
  }

  function renderClusterDiagram() {
    const coords = getNodeCoordinates(cluster.nodes.length);

    if (svgLinksEl) {
      svgLinksEl.innerHTML = '';
      for (let i = 0; i < cluster.nodes.length; i++) {
        for (let j = i + 1; j < cluster.nodes.length; j++) {
          const line = document.createElementNS('http://www.w3.org/2000/svg', 'line');
          line.setAttribute('x1', String(coords[i].x));
          line.setAttribute('y1', String(coords[i].y));
          line.setAttribute('x2', String(coords[j].x));
          line.setAttribute('y2', String(coords[j].y));
          const broken = !cluster.canCommunicate(cluster.nodes[i], cluster.nodes[j]);
          line.setAttribute('class', broken ? 'cluster-link is-severed' : 'cluster-link');
          svgLinksEl.appendChild(line);
        }
      }
    }

    nodeRingEl.innerHTML = '';
    cluster.nodes.forEach((node, idx) => {
      const card = document.createElement('article');
      const stateClass = node.state.toLowerCase();
      card.className = `raft-node-card ${stateClass}${node.isPartitioned ? ' partitioned' : ''}`;
      card.dataset.nodeId = node.id;
      card.style.left = `${coords[idx].x}%`;
      card.style.top = `${coords[idx].y}%`;

      const timeoutPct = Math.min(100, Math.round((node.elapsedSinceHeartbeat / node.electionTimeout) * 100));

      card.innerHTML = `
        <div class="node-card-header">
          <span class="node-id">${node.label}</span>
          <span class="node-state-pill">${node.state}</span>
        </div>
        <div class="node-card-meta">
          <span>Term <strong>${node.currentTerm}</strong></span>
          <span>Commit <strong>#${node.commitIndex}</strong></span>
        </div>
        <div class="node-card-sub">
          <span>Vote: ${node.votedFor || '—'}</span>
          <span>${node.isPartitioned ? 'Isolated' : `${node.electionTimeout}ms`}</span>
        </div>
        <div class="node-timer-track" aria-hidden="true">
          <div class="node-timer-fill" style="width: ${node.isAlive && node.state !== RAFT_NODE_STATES.LEADER ? timeoutPct : 0}%"></div>
        </div>
      `;

      card.addEventListener('click', () => {
        if (targetNodeSelect) {
          targetNodeSelect.value = node.id;
          updateKillButtonLabel();
        }
      });

      nodeRingEl.appendChild(card);
    });
  }

  function animatePackets(packets) {
    if (!packetLayerEl || !packets || packets.length === 0) return;
    const coords = getNodeCoordinates(cluster.nodes.length);
    const indexById = new Map(cluster.nodes.map((node, i) => [node.id, i]));

    packets.slice(0, 12).forEach((pkt, idx) => {
      const fromIdx = indexById.get(pkt.from);
      const toIdx = indexById.get(pkt.to);
      if (fromIdx === undefined || toIdx === undefined) return;

      const fromPos = coords[fromIdx];
      const toPos = coords[toIdx];

      const dot = document.createElement('div');
      const typeClass = pkt.type.toLowerCase().replace(/[^a-z]/g, '-');
      dot.className = `rpc-packet rpc-${typeClass}${pkt.delivered ? '' : ' is-dropped'}`;
      dot.title = `${pkt.type}: ${pkt.from} → ${pkt.to}`;
      dot.style.setProperty('--from-x', `${fromPos.x}%`);
      dot.style.setProperty('--from-y', `${fromPos.y}%`);
      dot.style.setProperty('--to-x', `${toPos.x}%`);
      dot.style.setProperty('--to-y', `${toPos.y}%`);
      dot.style.animationDelay = `${idx * 45}ms`;
      dot.textContent = pkt.type === 'RequestVote'
        ? 'RV'
        : pkt.type === 'VoteGranted'
          ? 'OK'
          : pkt.type === 'VoteDenied'
            ? 'NO'
            : pkt.type === 'Heartbeat' || pkt.type === 'HeartbeatAck'
              ? 'HB'
              : 'LOG';

      packetLayerEl.appendChild(dot);
      setTimeout(() => {
        dot.remove();
      }, 950 + idx * 45);
    });
  }

  function renderLogViewer() {
    if (!logEntriesBodyEl) return;
    if (cluster.logs.length === 0) {
      logEntriesBodyEl.innerHTML = '<tr><td colspan="5" class="empty-cell">No replicated commands yet. Submit a Docs API command above.</td></tr>';
      return;
    }

    logEntriesBodyEl.innerHTML = cluster.logs
      .map(
        (entry) => `
          <tr class="${entry.committed ? 'is-committed' : 'is-pending'}">
            <td>#${entry.index}</td>
            <td>T${entry.term}</td>
            <td class="cmd-cell"><code>${escapeHtml(entry.command)}</code></td>
            <td>${entry.acks ?? 1}/${cluster.getQuorumSize()}</td>
            <td><span class="commit-pill ${entry.committed ? 'committed' : 'uncommitted'}">${entry.committed ? 'Committed' : 'Uncommitted'}</span></td>
          </tr>
        `
      )
      .join('');
  }

  function renderEventStream() {
    if (!eventStreamEl) return;
    eventStreamEl.innerHTML = cluster.eventLog
      .slice(0, 14)
      .map(
        (ev) => `
          <li class="event-item event-${ev.kind}">
            <span class="event-term">T${ev.term}</span>
            <span class="event-msg">${escapeHtml(ev.message)}</span>
          </li>
        `
      )
      .join('');
  }

  function escapeHtml(text) {
    return String(text)
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;');
  }

  function renderAll(packets = []) {
    renderMetrics();
    renderClusterDiagram();
    renderLogViewer();
    renderEventStream();
    syncTargetNodeSelect();
    if (packets.length > 0) {
      animatePackets(packets);
    }
  }

  if (clusterSizeSelect) {
    clusterSizeSelect.addEventListener('change', () => {
      const count = Number.parseInt(clusterSizeSelect.value, 10) || 5;
      cluster.reset(count);
      const result = cluster.startElection('node-1');
      setStatus(`Reconfigured to ${count}-node cluster. ${result.leaderId} elected at Term ${result.term}.`, 'info');
      renderAll(result.packets);
    });
  }

  if (targetNodeSelect) {
    targetNodeSelect.addEventListener('change', updateKillButtonLabel);
  }

  if (startElectionBtn) {
    startElectionBtn.addEventListener('click', () => {
      const candidate =
        (targetNodeSelect && cluster.getNode(targetNodeSelect.value)?.isAlive && targetNodeSelect.value !== cluster.leaderId
          ? targetNodeSelect.value
          : null) ||
        cluster.nodes.find((n) => n.isAlive && n.id !== cluster.leaderId)?.id ||
        cluster.nodes.find((n) => n.isAlive)?.id ||
        'node-1';

      const result = cluster.startElection(candidate);
      setStatus(
        result.success
          ? `${candidate} won election at Term ${result.term} (${result.votes}/${cluster.nodeCount} votes).`
          : `Election failed for ${candidate}: ${result.reason}.`,
        result.success ? 'success' : 'warn'
      );
      renderAll(result.packets);
    });
  }

  if (splitVoteBtn) {
    splitVoteBtn.addEventListener('click', () => {
      const candidate = cluster.nodes.find((n) => n.isAlive)?.id || 'node-1';
      const result = cluster.startElection(candidate, { simulateSplitVote: true });
      setStatus(`Split vote in Term ${result.term}: ${candidate} got ${result.votes}/${result.quorum} votes and reverted to Follower.`, 'warn');
      renderAll(result.packets);
    });
  }

  if (sendHeartbeatBtn) {
    sendHeartbeatBtn.addEventListener('click', () => {
      const result = cluster.sendHeartbeats();
      setStatus(
        result.success
          ? `Leader ${result.leaderId} sent heartbeats (${result.acknowledgedNodes}/${cluster.nodeCount} acks).`
          : `Heartbeat failed: ${result.reason}.`,
        result.success && result.hasQuorum ? 'success' : 'warn'
      );
      renderAll(result.packets);
    });
  }

  if (killNodeBtn) {
    killNodeBtn.addEventListener('click', () => {
      const targetId = targetNodeSelect?.value || cluster.leaderId || 'node-1';
      const target = cluster.getNode(targetId);
      if (!target) return;

      if (target.isAlive) {
        const res = cluster.handleNodeFailure(targetId, false);
        setStatus(
          res.wasLeader
            ? `Leader ${targetId} killed! Trigger an election or tick timers to elect a replacement.`
            : `${targetId} killed.`,
          'danger'
        );
      } else {
        cluster.handleNodeFailure(targetId, true);
        setStatus(`${targetId} revived as Follower.`, 'info');
      }
      renderAll();
    });
  }

  if (partitionToggleBtn) {
    partitionToggleBtn.addEventListener('click', () => {
      const res = cluster.togglePartition();
      setStatus(
        res.active
          ? `Partition active: [${res.partitionedNodes.join(', ')}] isolated from majority.`
          : 'Network partition healed: full connectivity restored.',
        res.active ? 'warn' : 'success'
      );
      renderAll();
    });
  }

  if (autoSimBtn) {
    autoSimBtn.addEventListener('click', () => {
      if (autoSimTimer) {
        clearInterval(autoSimTimer);
        autoSimTimer = null;
        autoSimBtn.textContent = 'Start Auto-Heartbeat';
        autoSimBtn.setAttribute('aria-pressed', 'false');
        setStatus('Auto-heartbeat simulation paused.', 'info');
        return;
      }

      autoSimBtn.textContent = 'Pause Auto-Heartbeat';
      autoSimBtn.setAttribute('aria-pressed', 'true');
      setStatus('Auto-heartbeat & election timeout simulation running.', 'info');
      autoSimTimer = setInterval(() => {
        if (cluster.leaderId && cluster.getNode(cluster.leaderId)?.isAlive) {
          const hb = cluster.sendHeartbeats();
          renderAll(hb.packets);
        } else {
          const tick = cluster.tickTimers(75);
          const packets = tick.triggeredElections.flatMap((e) => e.packets || []);
          renderAll(packets);
        }
      }, 1200);
    });
  }

  if (resetClusterBtn) {
    resetClusterBtn.addEventListener('click', () => {
      const count = Number.parseInt(clusterSizeSelect?.value || '5', 10) || 5;
      cluster.reset(count);
      const res = cluster.startElection('node-1');
      setStatus(`Cluster reset to ${count} nodes. ${res.leaderId} elected at Term ${res.term}.`, 'info');
      renderAll(res.packets);
    });
  }

  if (logForm && commandInput) {
    logForm.addEventListener('submit', (event) => {
      event.preventDefault();
      const cmd = commandInput.value.trim();
      if (!cmd) {
        setStatus('Enter a command before replicating.', 'warn');
        return;
      }
      const res = cluster.replicateLog(cmd);
      setStatus(
        res.committed
          ? `Entry #${res.entry.index} committed across ${res.acks} nodes.`
          : `Entry NOT committed: ${res.reason}.`,
        res.committed ? 'success' : 'danger'
      );
      if (res.committed) {
        commandInput.value = '';
      }
      renderAll(res.packets);
    });
  }

  presetButtons.forEach((btn) => {
    btn.addEventListener('click', () => {
      if (commandInput) {
        commandInput.value = btn.dataset.presetCmd || '';
        commandInput.focus();
      }
    });
  });

  const initRes = cluster.startElection('node-1');
  setStatus(`Cluster online: ${initRes.leaderId} elected Leader for Term ${initRes.term}.`, 'success');
  renderAll(initRes.packets);
}

if (typeof document !== 'undefined') {
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initRaftConsensusUI);
  } else {
    initRaftConsensusUI();
  }
}
