package asg3

import (
	"log"
	"math/rand"
	"sync"
)

// Max random delay added to packet delivery
const maxDelay = 5

type ChandyLamportSim struct {
	time           int
	nextSnapshotId int
	nodes          map[string]*Node // key = node ID
	logger         *Logger
	lock           sync.RWMutex
	cond           *sync.Cond
	completedNodes map[int]int
	// TODO: You can add more fields here.

}

func NewSimulator() *ChandyLamportSim {
	sim := &ChandyLamportSim{
		time:           0,
		nextSnapshotId: 0,
		nodes:          make(map[string]*Node),
		logger:         NewLogger(),
		completedNodes: make(map[int]int),
	}
	sim.cond = sync.NewCond(&sim.lock)
	return sim
}

// ToDo: you may need to modify this if you modify the above struct

// Add a node to this simulator with the specified number of starting tokens
func (sim *ChandyLamportSim) AddNode(id string, tokens int) {
	node := CreateNode(id, tokens, sim)
	sim.nodes[id] = node
}

// Add a unidirectional link between two nodes
func (sim *ChandyLamportSim) AddLink(src string, dest string) {
	node1, ok1 := sim.nodes[src]
	node2, ok2 := sim.nodes[dest]
	if !ok1 {
		log.Fatalf("Node %v does not exist\n", src)
	}
	if !ok2 {
		log.Fatalf("Node %v does not exist\n", dest)
	}
	node1.AddOutboundLink(node2)
}

func (sim *ChandyLamportSim) ProcessEvent(event interface{}) {
	switch event := event.(type) {
	case PassTokenEvent:
		src := sim.nodes[event.src]
		src.SendTokens(event.tokens, event.dest)
	case SnapshotEvent:
		sim.StartSnapshot(event.nodeId)
	default:
		log.Fatal("Error unknown event: ", event)
	}
}

// Advance the simulator time forward by one step and deliver at most one packet per node
func (sim *ChandyLamportSim) Tick() {
	sim.time++
	sim.logger.NewEpoch()
	// Note: to ensure deterministic ordering of packet delivery across the nodes,
	// we must also iterate through the nodes and the links in a deterministic way
	for _, nodeId := range getSortedKeys(sim.nodes) {
		node := sim.nodes[nodeId]
		for _, dest := range getSortedKeys(node.outboundLinks) {
			link := node.outboundLinks[dest]
			// Deliver at most one packet per node at each time step to
			// establish total ordering of packet delivery to each node
			if !link.msgQueue.Empty() {
				e := link.msgQueue.Peek().(SendMsgEvent)
				if e.receiveTime <= sim.time {
					link.msgQueue.Pop()
					sim.logger.RecordEvent(
						sim.nodes[e.dest],
						ReceivedMsgRecord{e.src, e.dest, e.message})
					sim.nodes[e.dest].HandlePacket(e.src, e.message)
					break
				}
			}
		}
	}
}

// Return the receive time of a message after adding a random delay.
// Note: At each time step, only one message is delivered to a destination.
// This means that the message may be received *after* the time step returned in this function.
// See the clarification in the assignment document.
func (sim *ChandyLamportSim) GetReceiveTime() int {
	return sim.time + 1 + rand.Intn(maxDelay)
}

func (sim *ChandyLamportSim) StartSnapshot(nodeId string) {
	snapshotId := sim.nextSnapshotId
	sim.nextSnapshotId++
	sim.logger.RecordEvent(sim.nodes[nodeId], StartSnapshotRecord{nodeId, snapshotId})
	// TODO: Complete this method
	sim.lock.Lock()
	sim.completedNodes[snapshotId] = 0
	sim.lock.Unlock()

	// Start snapshot on the node
	node := sim.nodes[nodeId]
	node.lock.Lock()
	sim.nodes[nodeId].StartSnapshot(snapshotId)
	node.lock.Unlock()

}

func (sim *ChandyLamportSim) NotifyCompletedSnapshot(nodeId string, snapshotId int) {
	sim.logger.RecordEvent(sim.nodes[nodeId], EndSnapshotRecord{nodeId, snapshotId})
	sim.lock.Lock()
	sim.completedNodes[snapshotId]++
	sim.lock.Unlock()

	sim.cond.Broadcast()

	// TODO: Complete this method

}

func (sim *ChandyLamportSim) CollectSnapshot(snapshotId int) *GlobalSnapshot {

	// TODO: Complete this method
	snap := GlobalSnapshot{snapshotId, make(map[string]int), make([]*MsgSnapshot, 0)}
	sim.lock.Lock()
	for sim.completedNodes[snapshotId] < len(sim.nodes) {
		sim.cond.Wait()
	}
	sim.lock.Unlock()

	for _, nodeId := range getSortedKeys(sim.nodes) {
		node := sim.nodes[nodeId]
		node.lock.RLock()

		snap.tokenMap[nodeId] = node.snapshotTokens[snapshotId]
		snap.messages = append(snap.messages, node.recordedMessages[snapshotId]...)
		node.lock.RUnlock()

	}

	return &snap
}
