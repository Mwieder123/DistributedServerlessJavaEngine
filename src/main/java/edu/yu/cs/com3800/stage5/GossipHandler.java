package edu.yu.cs.com3800.stage5;

import edu.yu.cs.com3800.LoggingServer;
import edu.yu.cs.com3800.Message;
import edu.yu.cs.com3800.UDPMessageReceiver;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;

public class GossipHandler extends Thread implements LoggingServer {
    static final int GOSSIP = 3000;
    static final int FAIL = GOSSIP * 10;
    static final int CLEANUP = FAIL * 2;
    private LinkedBlockingQueue<Message> incomingMessages;
    private PeerServerImpl peerServer;

    Map<Long, Long[]> serverHeartbeats;
    private ConcurrentHashMap<Long, Boolean> deadServers;
    private ConcurrentHashMap<InetSocketAddress, Boolean> deadServerAddresses;
    private Map<Long,InetSocketAddress> peerIDtoAddress;

    private Logger logger;

    public GossipHandler(PeerServerImpl server, LinkedBlockingQueue<Message> incomingMessages, Map<Long, Long[]> serverHeartbeats, ConcurrentHashMap<Long, Boolean> deadServers, ConcurrentHashMap<InetSocketAddress, Boolean> deadServerAddresses, Map<Long, InetSocketAddress> peerIDtoAddress) throws IOException {
        this.incomingMessages = incomingMessages;
        this.peerServer = server;
        this.serverHeartbeats = serverHeartbeats;
        this.deadServerAddresses = deadServerAddresses;
        this.peerIDtoAddress = peerIDtoAddress;
        this.deadServers = deadServers;
        this.logger = initializeLogging(GossipHandler.class.getCanonicalName() + "-on-port-" + this.peerServer.getUdpPort());
    }

    @Override
    public void run() {
        while(!isInterrupted()) {
            try {
                Message gossipMessage = this.incomingMessages.take();
                Map<Long, Long[]> newHeartbeats = buildHeartBeatsMap(gossipMessage.getMessageContents());
                //String newHeartbeatString = heartBeatsToString(newHeartbeats);
                //this.logger.fine("Got new heartbeats: \n" + newHeartbeatString);
                updateMyHeartbeats(newHeartbeats, gossipMessage.getSenderPort());
                //this.logger.fine("Updated Heartbeats to have: \n" + heartBeatsToString(this.serverHeartbeats));

                //Report dead servers after my most recent update
                Set<Long> serverCopy = new HashSet<>(this.serverHeartbeats.keySet());
                for(Long server : serverCopy) {
                    Long[] values = serverHeartbeats.get(server);
                    InetSocketAddress address = peerIDtoAddress.get(server);

                    Duration timeElapsed = Duration.between(Instant.now(), Instant.ofEpochMilli(values[1]));
                    //System.out.println(timeElapsed.getSeconds());

                    if((timeElapsed.getSeconds() *-1) > (FAIL/1000)) {
                        //report the dead servers

                        //HAVE BUG THAT AFTER KILLING ONE EVERYTHING ELSE STARTS DYING
                        //HAVE NULL POINTER WHEN KILLING THE LEADER

                        if (!this.deadServers.containsKey(server)) {
                            this.peerServer.reportFailedPeer(server);
                           // - do this is peer server this.peerIDtoAddress.remove(server);
                            this.logger.fine(this.peerServer.getServerId() + ": no heartbeat from server " + server +" - SERVER FAILED");
                            System.out.println(this.peerServer.getServerId() + ": no heartbeat from server " + server +" - SERVER FAILED");
                            //Just fot testing
                            //System.out.println(this.peerIDtoAddress);
                        }
                    }

                    if((timeElapsed.getSeconds() *-1) > (CLEANUP/1000)) {
                        //Time to clean up dead servers
                       // this.deadServers.remove(server);
                       // this.deadServerAddresses.remove(address);
                        this.serverHeartbeats.remove(server);

                        this.logger.fine("Peer " + server + " cleaned up and removed from the system");
                    }
                }

            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private synchronized Map<Long, Long[]> buildHeartBeatsMap(byte[] messageContents) {
        Map<Long, Long[]> newHeartbeats = new HashMap<>();
        ByteBuffer buffer = ByteBuffer.wrap(messageContents);

        while(buffer.hasRemaining()) {
            Long key = buffer.getLong();
            if(!serverHeartbeats.containsKey(key) || deadServers.containsKey(key)) {
                //it was removed or is dead so ignore its heartbeat
              //  System.out.printf("Not puttimg %d in the map", key);
                long heartbeatSequence = buffer.getLong();
                long timestamp = buffer.getLong();
                continue;
            }
            long heartbeatSequence = buffer.getLong();
            long timestamp = buffer.getLong();

            Long[] data = {heartbeatSequence, timestamp};
            newHeartbeats.put(key, data);
        }
        return newHeartbeats;
    }

    private synchronized void updateMyHeartbeats(Map<Long, Long[]> newHeartbeats, int senderPort) {
        for(Long server : newHeartbeats.keySet()) {
            if(!serverHeartbeats.containsKey(server) || deadServers.containsKey(server)) {
                //it was removed or is dead so ignore its heartbeat
                continue;
            }
            Long[] myData = this.serverHeartbeats.get(server);
            Long[] newData = newHeartbeats.get(server);

            if(!this.peerIDtoAddress.containsKey(server)) {
                //Server is dead, don't update the heartbeat
                continue;
            }

            if(newData[0] > myData[0] || this.peerIDtoAddress.get(server).getPort() == senderPort) {
                //Sender always has newest version of its sequence number
                myData[0] = newData[0];
                Instant now = Instant.now();
                myData[1] = now.toEpochMilli();

                this.logger.fine(String.format("%d: updated %d's heartbeat sequence to %d based on message from server on port %d at node time %s."
                , this.peerServer.getServerId(), server, myData[0], senderPort, Instant.ofEpochMilli(myData[1])));
            }
        }
    }
    private synchronized String heartBeatsToString(Map<Long, Long[]> heartbeats) {
        StringBuilder sb = new StringBuilder();
        for(Long server : heartbeats.keySet()) {
            Long[] myData = heartbeats.get(server);
            sb.append(server).append(": Sequence:").append(myData[0]).append(", Timestamp: ").append(myData[1]).append("\n");
        }
        return sb.toString();
    }
}
