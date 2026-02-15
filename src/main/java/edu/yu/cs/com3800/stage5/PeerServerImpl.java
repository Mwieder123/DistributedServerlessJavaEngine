package edu.yu.cs.com3800.stage5;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import edu.yu.cs.com3800.*;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;

public class PeerServerImpl extends Thread implements PeerServer {
    private ServerState serverState;
    private Long serverId;
    private long peerEpoch;
    private InetSocketAddress address;
    private int udpPort;
    private int quorumSize;

    private volatile boolean isShutdown = false;
    private volatile boolean isRunning = false;
    private LinkedBlockingQueue<Message> outgoingMessages;
    private LinkedBlockingQueue<Message> incomingMessages;

    private LinkedBlockingQueue<Message> gossipMessages;
    private LinkedBlockingQueue<Message> electionMessages;

    private volatile Vote currentLeader;
    private Map<Long,InetSocketAddress> peerIDtoAddress;

    private HttpServer httpServer;


    private UDPMessageReceiver receiveThread;
    private UDPMessageSender sendThread;

    ConcurrentHashMap<Long, Boolean> deadServers = new ConcurrentHashMap<>();
    ConcurrentHashMap<InetSocketAddress, Boolean> deadServerAddresses = new ConcurrentHashMap<>();
    Map<Long, Long[]> serverHeartbeats = new ConcurrentHashMap<>();
    static final int GOSSIP = 3000;
    static final int FAIL = GOSSIP * 10;
    static final int CLEANUP = FAIL * 2;
    GossipSender gossipSender;
    GossipHandler gossipHandler;
    UDPMessageSplitter udpMessageSplitter;

    private Thread jobThread;

    private Long gatewayId;
    private int gatewayPort;
    private int numberOfObservers;

    public PeerServerImpl(int udpPort, long peerEpoch, Long serverId, Map<Long,InetSocketAddress> peerIDtoAddress, Long gatewayID, int numberOfObservers) throws IOException {
        if(this.serverState == null){
            this.serverState = ServerState.LOOKING;
        }

        this.serverId = serverId;
        if(!Objects.equals(serverId, gatewayID)){
            //Don't modify the owners original map
            this.peerIDtoAddress = new ConcurrentHashMap<>(peerIDtoAddress);
        }
        else{
            //Ensure same map copy between gateway and its peerImplServer
            this.peerIDtoAddress = peerIDtoAddress;
        }
        this.udpPort = udpPort;
        this.peerEpoch = peerEpoch;

        this.outgoingMessages = new LinkedBlockingQueue<>();
        this.incomingMessages = new LinkedBlockingQueue<>();
        this.gossipMessages = new LinkedBlockingQueue<>();
        this.electionMessages = new LinkedBlockingQueue<>();
//        Whenever a node switches its state (e.g. due to leader failure), it should log & System.out.println “[insert this
//        node’s ID here]: switching from [old state] to [new state]”
        this.currentLeader = null;
        this.gatewayId = gatewayID;
        this.numberOfObservers = numberOfObservers;

        //Add in arrays for heartbeat map
        for(Long serverIds : peerIDtoAddress.keySet()){
            Long[] values = {0L, System.currentTimeMillis()};
            this.serverHeartbeats.put(serverIds, values);
        }
        Long[] myValues = {0L, System.currentTimeMillis()};
        this.serverHeartbeats.put(serverId, myValues);

        for(Long id : peerIDtoAddress.keySet()){
            if(id == gatewayID){
                this.gatewayPort = peerIDtoAddress.get(id).getPort();
                break;
            }
        }

        //Need to account for Quorum size and not subtract twice if server in addresses is an observer itself
        if(this.peerIDtoAddress.containsKey(serverId)){
            this.address = this.peerIDtoAddress.remove(serverId);
            //don't count observers in the quorum size
            this.quorumSize = (peerIDtoAddress.size()-numberOfObservers) / 2 + 1;
        }
        else{
            this.address = new InetSocketAddress("localhost", udpPort);
            //don't count observers in the quorum size
            this.quorumSize = (peerIDtoAddress.size()+1 - numberOfObservers) / 2 + 1;
        }

        this.httpServer = HttpServer.create(new InetSocketAddress(udpPort+4), 0);
    }

    @Override
    public void run() {
        //step 1: create and run thread that sends broadcast messages
        //step 2: create and run thread that listens for messages sent to this server
        //step 3: main server loop
        this.isRunning = true;
        try{
            this.udpMessageSplitter = new UDPMessageSplitter(this.incomingMessages, this.electionMessages, this.gossipMessages, this.udpPort);
            Util.startAsDaemon(this.udpMessageSplitter, "UDPMessageSplitter-on port " + this.udpPort);

            this.receiveThread = new UDPMessageReceiver(incomingMessages, address, udpPort, this);
            this.receiveThread.setDaemon(true);
            this.sendThread = new UDPMessageSender(outgoingMessages, udpPort);
            this.sendThread.setDaemon(true);
            this.sendThread.start();
            this.receiveThread.start();

            //HTTP For Logging files
           // this.httpServer.createContext("/SummaryLogFile", new LoggingHandler("../"));
            //this.httpServer.createContext("/VerboseLogFile", new LoggingHandler())

            this.gossipSender = new GossipSender(this, peerIDtoAddress.keySet(), this.serverHeartbeats, this.outgoingMessages, this.deadServers);
            Util.startAsDaemon(this.gossipSender, "GossipSender on port" + udpPort);

            this.gossipHandler = new GossipHandler(this, this.gossipMessages, this.serverHeartbeats, this.deadServers, this.deadServerAddresses, this.peerIDtoAddress);
            Util.startAsDaemon(this.gossipHandler, "GossipHandler on port" + udpPort);

         //   InetSocketAddress gossipAddress = new InetSocketAddress("localhost", udpPort+4);
           // this.gossipUDPReceiver = new UDPGossipReceiver(gossipOutgoingMessages, gossipAddress, udpPort+4, this);
           // Util.startAsDaemon(this.gossipUDPReceiver, "GossipReceiver-on port " + udpPort+4);
           // this.gossipUDPSender = new UDPGossipSender(gossipOutgoingMessages, udpPort+4);
           // Util.startAsDaemon(this.gossipUDPSender, "GossipSender-on port " + udpPort+4);

            while (!this.isInterrupted()){
                switch (getPeerState()){
                    case LOOKING:
                        //start leader election, set leader to the election winner
                        ElectionLogger electionLogger = new ElectionLogger(this.udpPort);
                        Logger logger = electionLogger.getLogger();
                        this.currentLeader = new LeaderElection(this, this.electionMessages, logger).lookForLeader();
                        break;

                    case FOLLOWING:
                        if (this.jobThread == null) {
                            JobLogger jobLogger = new JobLogger(this.udpPort);
                            Logger jl = jobLogger.getLogger();
                            JavaRunnerFollower follower = new JavaRunnerFollower(this, this.peerIDtoAddress.get(this.currentLeader.getProposedLeaderID()),jl);
                            this.jobThread = follower;
                            follower.start();
                        }
                        if(this.jobThread instanceof RoundRobinLeader){
                            this.jobThread.interrupt();
                            this.jobThread = null;
                        }
                        break;
                    case LEADING:
                        if(this.jobThread == null){
                            JobLogger jobLogger = new JobLogger(this.udpPort);
                            Logger jl = jobLogger.getLogger();

                            LinkedBlockingQueue<Message> messageQueue = new LinkedBlockingQueue<>();
                            LinkedBlockingQueue<OutputStream> clientOS = new LinkedBlockingQueue<>();
                            //Give the proper message queue
                            RoundRobinLeader leader = new RoundRobinLeader(this,messageQueue, clientOS,new ArrayList<>(this.peerIDtoAddress.values()), jl);
                            this.jobThread = leader;
                            leader.start();

                            TCPServer tcpServer = new TCPServer(this.getUdpPort()+2, messageQueue, clientOS);
                            Util.startAsDaemon(tcpServer, "TCP Server");
                        }
                        if(this.jobThread instanceof JavaRunnerFollower){
                            this.jobThread.interrupt();
                            this.jobThread = null;
                        }
                        break;
                    case OBSERVER:
                        //Deal with observer in future stages
                        if(this.currentLeader == null){
                            ElectionLogger electionLoggerObs = new ElectionLogger(this.udpPort);
                            Logger loggerObs = electionLoggerObs.getLogger();
                            this.currentLeader = new LeaderElection(this, this.electionMessages, loggerObs).lookForLeader();
                        }
                        break;
                }
            }
        }
        catch (Exception e) {
            //code...
        }
    }
    public class LoggingHandler implements HttpHandler {
        String filePath;

        public LoggingHandler(String filePath) {
            this.filePath = filePath;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            BufferedInputStream reader = new BufferedInputStream(new FileInputStream(filePath));

            while(true){
                if(reader.available() > 0){
                    //reader.read()

                }
                else{
                    try {
                        sleep(300);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
        }
    }

    @Override
    public void shutdown() {
        //DO check if already shutdown/run already started
        if(this.isShutdown){
            throw new IllegalStateException("Server is already shut down");
        }
        if(!this.isRunning){
            throw new IllegalStateException("Server is not running");
        }
        this.isShutdown = true;
        this.isRunning = false;
        this.sendThread.shutdown();
        this.receiveThread.shutdown();
        this.jobThread.interrupt();
        interrupt();
    }

    @Override
    public void setCurrentLeader(Vote v) throws IOException {
        this.currentLeader = v;
    }

    @Override
    public Vote getCurrentLeader() {
        //Will be null if no leader set
        return this.currentLeader;
    }

    @Override
    public void sendMessage(Message.MessageType type, byte[] messageContents, InetSocketAddress target) throws IllegalArgumentException {
        Message messageToSend;

        if(type == Message.MessageType.ELECTION){
            //Election message has no request ID
            messageToSend = new Message(type, messageContents, this.address.getHostName(), this.address.getPort(), target.getHostName(), target.getPort());
        }
        else if(type == Message.MessageType.GOSSIP){
            messageToSend = new Message(type, messageContents, this.address.getHostName(), this.address.getPort()+4, target.getHostName(), target.getPort());
        }
        else{
            //Work or Completed Work Request has a Request Id to be extracted from the message and to send with
            long requestId = findRequestId(messageContents);
            //Remove the requestId from the message contents
            byte[] newArray = Arrays.copyOfRange(messageContents, 0, messageContents.length - 8);
            //Send the message with the requestId
            messageToSend = new Message(type, newArray, this.address.getHostName(), this.address.getPort(), target.getHostName(), target.getPort(), requestId);
        }

        if(type == Message.MessageType.GOSSIP){
           // this.gossipOutgoingMessages.offer(messageToSend);
        }
        else{
            this.outgoingMessages.offer(messageToSend);
        }
    }

    @Override
    public void sendBroadcast(Message.MessageType type, byte[] messageContents) {
        for(Long id : peerIDtoAddress.keySet()){
            //Own peer id is already removed from the key set
            InetSocketAddress address = this.peerIDtoAddress.get(id);
            Message messageToSend = new Message(type, messageContents, this.address.getHostName(), this.address.getPort(), address.getHostName(), address.getPort());
            this.outgoingMessages.offer(messageToSend);
        }
    }

    @Override
    public ServerState getPeerState() {
        return this.serverState;
    }

    @Override
    public void setPeerState(ServerState newState) {
        this.serverState = newState;
    }

    @Override
    public Long getServerId() {
        return this.serverId;
    }

    @Override
    public long getPeerEpoch() {
        return this.peerEpoch;
    }

    @Override
    public InetSocketAddress getAddress() {
        return this.address;
    }

    @Override
    public int getUdpPort() {
        return this.udpPort;
    }

    @Override
    public InetSocketAddress getPeerByID(long peerId) {
        return this.peerIDtoAddress.get(peerId);
    }

    @Override
    public int getQuorumSize() {
        return this.quorumSize;
    }

    @Override
    public void reportFailedPeer(long peerID){
        InetSocketAddress deadAddress = this.getPeerByID(peerID);
        this.deadServers.put(peerID, true);
        this.deadServerAddresses.put(deadAddress, true);
        this.peerIDtoAddress.remove(peerID);

        //Do other logic as well like adjust quorum size
        int isGateway = Objects.equals(this.serverId, this.gatewayId) ? 1 : 0;
        this.quorumSize = ((this.peerIDtoAddress.size()+1 - isGateway) /2) +1;

        if(this.currentLeader == null || this.currentLeader.getProposedLeaderID() == peerID){
            //The leader is dead
            System.out.printf("Node %d is switching from Follower To Looking", this.getServerId());
            //logic for follower
            if(this.serverState == ServerState.FOLLOWING){
                JavaRunnerFollower follower = (JavaRunnerFollower) this.jobThread;
                follower.reportDeadLeader();
                Map<Long, String> results = follower.getStoredResults();
            }
            this.currentLeader = null;

            this.peerEpoch++;
            this.setPeerState(ServerState.LOOKING);
            //run an election will happen as it is in looking state
            //ignore old epoch numbers

            //logic for gateway
            //Handler method deals with it, blocks until a new leader is found with queuing the request
        }

        else{
            //A follower is DEAD, if I'm a follower UDP messages are ignored in UDP Message receiver,
            //If I'm a leader send the dead id to my round robin leader thread
            if(this.getPeerState() == ServerState.LEADING){
                RoundRobinLeader leader = (RoundRobinLeader) this.jobThread;
                leader.reportDeadFollower(deadAddress);
            }
        }

        //Check if new leader elecetion needed
        //remove dead node from leader worler list
    }

    @Override
    public boolean isPeerDead(long peerID){
        return this.deadServers.containsKey(peerID);
    }

    @Override
    public boolean isPeerDead(InetSocketAddress address){
        return this.deadServerAddresses.containsKey(address);
    }

    private long findRequestId(byte[] message){
        ByteBuffer bytesMessage = ByteBuffer.wrap(message);
        bytesMessage.position(bytesMessage.capacity()-8);
        return bytesMessage.getLong();
    }

    class ElectionLogger implements LoggingServer{
        Logger logger;

        public ElectionLogger(int port) throws IOException {
            this.logger = initializeLogging(ElectionLogger.class.getCanonicalName() + "-on-server-with-udpPort-" + port);
        }

        public Logger getLogger(){
            return this.logger;
        }
    }
    private class JobLogger implements LoggingServer{
        Logger logger;

        public JobLogger(int port) throws IOException {
            this.logger = initializeLogging(JobLogger.class.getCanonicalName() + "-on-server-with-udpPort-" + port);
        }

        public Logger getLogger(){
            return this.logger;
        }
    }
}