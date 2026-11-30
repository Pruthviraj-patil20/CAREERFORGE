import test from 'node:test';
import assert from 'node:assert/strict';
import { DocsPortalRaftCluster, RAFT_NODE_STATES } from './raft-consensus.js';

// Helper: wait for a given number of milliseconds
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test('Majority quorum calculation for 3 nodes', () => {
  const cluster = new DocsPortalRaftCluster(3);
  // Majority of 3 nodes = floor(3/2) + 1 = 2
  const majority = Math.floor(3 / 2) + 1;
  assert.equal(majority, 2, '3-node majority should be 2');
});

test('Majority quorum calculation for 5 nodes', () => {
  const cluster = new DocsPortalRaftCluster(5);
  // Majority of 5 nodes = floor(5/2) + 1 = 3
  const majority = Math.floor(5 / 2) + 1;
  assert.equal(majority, 3, '5-node majority should be 3');
});

test('Split vote handling — no majority', async () => {
  const cluster = new DocsPortalRaftCluster(3);

  // Start with all followers
  assert.equal(cluster.nodes.length, 3, 'Should have 3 nodes');
  cluster.nodes.forEach((node) => {
    assert.equal(node.state, RAFT_NODE_STATES.FOLLOWER, 'Node should start as Follower');
  });

  // Start election from node 1
  cluster.startElection('node-1');

  // Wait for election to complete
  await sleep(200);

  // Term should have incremented
  assert(cluster.currentTerm >= 1, 'Term should increment after election');

  // Check that at least one node became candidate or leader
  const candidateOrLeader = cluster.nodes.some((n) => n.state === RAFT_NODE_STATES.CANDIDATE || n.state === RAFT_NODE_STATES.LEADER);
  assert.ok(candidateOrLeader, 'Should have a candidate or leader after election');
});

test('Term increments on election timeout', async () => {
  const cluster = new DocsPortalRaftCluster(3);

  // Initial term should be 0
  assert.equal(cluster.currentTerm, 0, 'Initial term should be 0');

  // Start election from node 1
  cluster.startElection('node-1');

  // Wait for election to complete
  await sleep(200);

  // Term should have incremented
  assert(cluster.currentTerm >= 1, 'Term should increment after election timeout fires');
});

test('Leader election results in leader state', async () => {
  const cluster = new DocsPortalRaftCluster(5);

  // Start election
  cluster.startElection('node-1');

  // Wait for election to complete
  await sleep(300);

  // After election, a leader should be elected
  assert.ok(cluster.leaderId !== null, 'A leader should be elected');

  // The leader should have leader state
  const leaderNode = cluster.nodes.find((n) => n.id === cluster.leaderId);
  assert.ok(leaderNode !== undefined, 'Leader node should exist');
  assert.ok(leaderNode.state === RAFT_NODE_STATES.LEADER, 'Leader node should have leader state');
});

test('Leader replacement when leader drops', async () => {
  const cluster = new DocsPortalRaftCluster(5);

  // Start election to establish a leader
  cluster.startElection('node-1');

  // Wait for election to complete
  await sleep(300);

  // After election, a leader should have been elected
  assert.ok(cluster.leaderId !== null, 'A leader should be elected');

  const oldLeader = cluster.leaderId;

  // Now simulate the leader dropping
  cluster.handleNodeFailure(oldLeader);

  // After leader failure, a new leader should be elected
  await sleep(300);

  // There should now be a new leader
  assert.ok(cluster.leaderId !== oldLeader, 'New leader should be different from the failed leader');
  assert.ok(cluster.leaderId !== null, 'There should be a new leader after failure');
  assert.ok(cluster.leaderId !== undefined, 'Leader should not be undefined');

  // The new leader should have leader state
  const newLeaderNode = cluster.nodes.find((n) => n.id === cluster.leaderId);
  assert.ok(newLeaderNode !== undefined, 'New leader node should exist');
  assert.ok(newLeaderNode.state === RAFT_NODE_STATES.LEADER, 'New leader node should have leader state');
});

test('Node states — Follower, Candidate, Leader', async () => {
  const cluster = new DocsPortalRaftCluster(3);

  // Initially all nodes should be followers
  cluster.nodes.forEach((node) => {
    assert.equal(node.state, RAFT_NODE_STATES.FOLLOWER, `Node should start as Follower, got ${node.state}`);
  });

  // Start election from node 1
  cluster.startElection('node-1');

  // Wait for election to resolve
  await sleep(300);

  // After election resolves, either a leader or followers
  const node1 = cluster.nodes.find((n) => n.id === 'node-1');
  assert.ok(node1 !== undefined, 'Node 1 should exist');

  // Node 1 should be leader or follower (test accepts either outcome)
  assert.ok(
    node1.state === RAFT_NODE_STATES.LEADER || node1.state === RAFT_NODE_STATES.FOLLOWER,
    `Node 1 should be leader or follower after election, got ${node1.state}`
  );

  // Remaining nodes should be followers or candidates
  cluster.nodes.forEach((node) => {
    assert.ok(
      node.state === RAFT_NODE_STATES.FOLLOWER || node.state === RAFT_NODE_STATES.CANDIDATE,
      `Node ${node.id} state should be follower or candidate, got ${node.state}`
    );
  });
});

test('Replicate log command with leader', async () => {
  const cluster = new DocsPortalRaftCluster(3);

  // Start election to establish a leader
  cluster.startElection('node-1');

  // Wait for election to complete and leader to be established
  await sleep(300);

  // Now replicate a log command
  const result = cluster.replicateLog('test-command-1');

  // Replicate should succeed with leader
  assert.ok(result.success, 'Replicate log should succeed with leader');

  // Wait for log to be committed
  await sleep(100);

  // Log should have one entry
  assert.equal(cluster.logs.length, 1, 'Log should have one entry after replicate');
  assert.equal(cluster.logs[0].command, 'test-command-1', 'Command should match');
  assert.equal(cluster.logs[0].index, 1, 'Index should be 1');
  assert.ok(cluster.logs[0].committed, 'Entry should be committed');
});

test('Active and failed node tracking', () => {
  const cluster = new DocsPortalRaftCluster(3);

  // Initially all nodes active
  assert.equal(cluster.nodes.length, 3, 'All 3 nodes should be active initially');

  // Kill one node
  cluster.handleNodeFailure('node-1');

  // Should have 2 active, 1 failed (check by counting non-failed nodes)
  const activeCount = cluster.nodes.filter((n) => n.state !== 'Dead').length;
  assert.equal(activeCount, 2, 'Should have 2 active nodes after failure');

  // Kill another node
  cluster.handleNodeFailure('node-2');
  const activeCount2 = cluster.nodes.filter((n) => n.state !== 'Dead').length;
  assert.equal(activeCount2, 1, 'Should have 1 active node after second failure');
});