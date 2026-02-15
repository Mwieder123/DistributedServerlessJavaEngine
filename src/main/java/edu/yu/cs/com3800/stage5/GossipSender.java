package edu.yu.cs.com3800.stage5;

import edu.yu.cs.com3800.LoggingServer;
import edu.yu.cs.com3800.Message;
import edu.yu.cs.com3800.PeerServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;

public class GossipSender extends Thread implements LoggingServer {
    static final int GOSSIP = 3000;
    static final int FAIL = GOSSIP * 10;
    static final int CLEANUP = FAIL * 2;
    private PeerServerImpl peerServer;

    private ArrayList<Long> serverIds;
    Map<Long, Long[]> serverHeartbeats;
    private LinkedBlockingQueue<Message> outgoingMessages;
    private ConcurrentHashMap<Long, Boolean> deadServers;

    private Logger logger;


    public GossipSender(PeerServerImpl server, Set<Long> serverIdSet, Map<Long, Long[]> serverHeartbeats, LinkedBlockingQueue<Message> outgoingMessages, ConcurrentHashMap<Long, Boolean> deadServers) throws IOException {
        this.peerServer = server;
        this.serverIds = new ArrayList<>(serverIdSet);
        this.serverHeartbeats = serverHeartbeats;
        this.outgoingMessages = outgoingMessages;
        this.deadServers = deadServers;
        this.logger = initializeLogging(GossipSender.class.getCanonicalName() + "-on-port-" + this.peerServer.getUdpPort());
    }

    @Override
    public void run() {
        while(!isInterrupted()) {
            if (this.peerServer.getPeerState() != PeerServer.ServerState.LOOKING) {
                //Add logic to avoid heartbeats to dead servers

                //first update my heartbeat sequence
                Long[] myValues = serverHeartbeats.get(this.peerServer.getServerId());
                this.logger.fine("Updating my values");
                myValues[0] = myValues[0] + 1;
                Instant now = Instant.now();
                myValues[1] = now.toEpochMilli();

                //Find random server to update
                Long serverToUpdate = this.serverIds.get((int) (Math.random()*this.serverIds.size()));
                while(this.deadServers.containsKey(serverToUpdate)){
                    //Ensure the server I'm sending to is alive
                    //testing
                   // System.out.printf("Server #%d is on my dead list, choosing a different server", serverToUpdate);
                    serverToUpdate = this.serverIds.get((int) (Math.random()*this.serverIds.size()));
                }
                this.logger.fine("Sending heartbeat to server: " + serverToUpdate);

                //Send the message and sleep before sending another one
                byte[] messageContents = getGossipMessage(serverToUpdate);
                // Map<Long, Long[]> rebuiltMap = buildPeerMap(messageContents);
                //String stringMap = heartBeatsToString(rebuiltMap);
                InetSocketAddress oldAddress = this.peerServer.getPeerByID(serverToUpdate);
                // InetSocketAddress newAddress = new InetSocketAddress("localhost", this.peerServer.getPeerByID(serverToUpdate).getPort()+4);
                if(this.deadServers.containsKey(serverToUpdate)){
                    //this server is swimming with the fishes
                    continue;
                }
                Message message = new Message(Message.MessageType.GOSSIP, messageContents, this.peerServer.getAddress().getHostName(), this.peerServer.getUdpPort(), oldAddress.getHostName(), oldAddress.getPort());
                this.outgoingMessages.offer(message);
                this.logger.fine("Sent the heartbeat and going to sleep");
                try {
                    sleep(GOSSIP);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        }
    }

    private synchronized byte[] getGossipMessage(Long receiverId) {
        /*
        size of buffer =
        1 long (serverId) = 8 bytes
        1 long (heartbeatSequenceNumber) = 8 bytes
        1 long.Bytes (timestamp)

        all per server
        so size 24*serverIds.size()
        */
        int bufferSize = 24 * this.serverHeartbeats.size();
        ByteBuffer buffer = ByteBuffer.allocate(bufferSize);
        buffer.clear();

        for(Long id : this.serverHeartbeats.keySet()) {
            Long[] heartbeats = this.serverHeartbeats.get(id);
            Long seqNumber = heartbeats[0];
            Long timestamp = heartbeats[1];

            buffer.putLong(id);
            buffer.putLong(seqNumber);
            buffer.putLong(timestamp);
        }
        buffer.flip();

        return buffer.array();
    }
}
