package edu.yu.cs.com3800.stage5;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import edu.yu.cs.com3800.LoggingServer;
import edu.yu.cs.com3800.PeerServer;
import edu.yu.cs.com3800.Util;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.logging.Logger;

public class GatewayServer extends Thread implements LoggingServer {
    private HttpServer httpServer;
    private InetSocketAddress leaderAddress;
    private int leaderTCPPort;
    private final PeerServer.ServerState state = PeerServer.ServerState.OBSERVER;
    private GatewayPeerServerImpl peerServer;
    private ConcurrentHashMap<Integer, String> cache;
    private ConcurrentHashMap<Long, String> requestMap;
    private ConcurrentHashMap<Long, InetSocketAddress> peerIdToAddressMap;

    //Store the requests

    private Logger logger;

    public GatewayServer(int httpPort, int peerPort, long peerEpoch, Long serverID,
                         ConcurrentHashMap<Long, InetSocketAddress> peerIDtoAddress, int numberOfObservers) throws IOException {
        this.httpServer = HttpServer.create(new InetSocketAddress(httpPort), 0);
        this.peerIdToAddressMap = new ConcurrentHashMap<>(peerIDtoAddress); //Don't modify the owners original map
        GatewayPeerServerImpl newPeerServer = new GatewayPeerServerImpl(peerPort, peerEpoch, serverID, this.peerIdToAddressMap, serverID, numberOfObservers);
        newPeerServer.setPeerState(PeerServer.ServerState.OBSERVER);
        this.peerServer = newPeerServer;
        this.requestMap = new ConcurrentHashMap<>();

        this.logger = initializeLogging(GatewayServer.class.getCanonicalName() + "-on-server-with-udpPort-" + httpPort);

    }

    @Override
    public void run() {
        this.peerServer.start();
        this.cache = new ConcurrentHashMap<>();
        this.leaderTCPPort = this.peerServer.getLeaderUDPPort()+2;
        this.leaderAddress = new InetSocketAddress("localhost", this.leaderTCPPort-2);


        this.logger.fine("The Leader Port was set to: " + this.leaderTCPPort);

        ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors() * 2);
        this.httpServer.setExecutor(executor);
        try {
            this.httpServer.createContext("/compileandrun", new SimpleHandler(this, this.leaderTCPPort, this.leaderAddress,this.cache, this.requestMap));
            this.httpServer.createContext("/LeaderRequest", new LeaderHandler(this.getPeerServer(), this.peerIdToAddressMap));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        this.httpServer.start();

        this.logger.fine("HTTP Server Started on port: " + this.httpServer.getAddress().getPort());

    }


    public GatewayPeerServerImpl getPeerServer(){
        return this.peerServer;
    }
    public void shutdown(){
        this.peerServer.shutdown();
        this.httpServer.stop(0);
    }

    public void reportDeadLeader(){
        //do logic of request quyeuing
        this.leaderTCPPort = this.peerServer.getLeaderUDPPort()+2;
    }
    class LeaderHandler implements HttpHandler {
        static GatewayPeerServerImpl gatewayPeerServer;
        static ConcurrentHashMap<Long, InetSocketAddress> peerIdToAddressMap;

        public LeaderHandler(GatewayPeerServerImpl gatewayPeerServer, ConcurrentHashMap<Long, InetSocketAddress> peerIdToAddressMap) {
            LeaderHandler.gatewayPeerServer = gatewayPeerServer;
            LeaderHandler.peerIdToAddressMap = peerIdToAddressMap;
        }
        public void handle(HttpExchange exchange) throws IOException {
            //I need the list of nodes and their statuses
            String method = exchange.getRequestMethod();
            if(!method.equalsIgnoreCase("GET")) {
                exchange.sendResponseHeaders(405, 0);
                exchange.getResponseBody().close();
                return;
            }

            if(gatewayPeerServer.getLeaderID() == null){
                String result = "No Current Leader";
                byte[] stringBytes = result.getBytes();
                exchange.sendResponseHeaders(200, stringBytes.length);
                OutputStream os = exchange.getResponseBody();
                os.write(stringBytes);
                os.flush();
                os.close();
            }
            byte[] peerIdBytes = getPeerIds();


            //FOR TESTING
           // System.out.println(LeaderHandler.peerIdToAddressMap);

            exchange.sendResponseHeaders(200, peerIdBytes.length);
            OutputStream os = exchange.getResponseBody();
            os.write(peerIdBytes);
            os.flush();
            os.close();
        }
        private byte[] getPeerIds() {
        /*
        size of buffer =
        1 long (serverId) = 8 bytes
        1 int (port) = 4 bytes
        1 byte (isLeader)

        all per server
        so size 13*serverIds.size()
        */
            int bufferSize = 13 * LeaderHandler.peerIdToAddressMap.size();
            ByteBuffer buffer = ByteBuffer.allocate(bufferSize);
            buffer.clear();

            for(Long id : LeaderHandler.peerIdToAddressMap.keySet()) {
                Long serverId = id;
                int serverPort = peerIdToAddressMap.get(id).getPort();
                byte isLeader = (byte) (Objects.equals(serverId, gatewayPeerServer.getLeaderID()) ? 1: 0);

                buffer.putLong(serverId);
                buffer.putInt(serverPort);
                buffer.put(isLeader);
            }
            buffer.flip();

            return buffer.array();
        }
    }

    class SimpleHandler implements HttpHandler, LoggingServer {
        static int leaderTCPPort;
        static InetSocketAddress leaderAddress;
        static ConcurrentHashMap<Integer, String> cache;
        static ConcurrentHashMap<Long, String> requestMap;
        static GatewayServer server;
        private volatile long requestId;
        private Logger logger;

        SimpleHandler(GatewayServer server, int leaderTCPPort, InetSocketAddress leaderAddress,ConcurrentHashMap<Integer, String> cache, ConcurrentHashMap<Long, String> requestMap) throws IOException {
            SimpleHandler.leaderTCPPort = leaderTCPPort;
            SimpleHandler.leaderAddress = leaderAddress;
            SimpleHandler.cache = cache;
            SimpleHandler.requestMap = requestMap;
            SimpleHandler.server = server;

            this.logger = initializeLogging(SimpleHandler.class.getCanonicalName());
        }
        public void handle(HttpExchange exchange) throws IOException {
            this.logger.fine("In the handle method");
            //Check that method is post
            String method = exchange.getRequestMethod();
            if(!method.equalsIgnoreCase("POST")) {
                exchange.sendResponseHeaders(405, 0);
                exchange.getResponseBody().close();
                return;
            }

            //Check correct contentType
            String contentType = exchange.getRequestHeaders().getFirst("Content-Type");
            if(!contentType.equals("text/x-java-source")){
                exchange.sendResponseHeaders(400,0);
                exchange.getResponseBody().close();
                return;
            }

            //Get IS and OS of exchange
            InputStream isClient = exchange.getRequestBody();
            OutputStream osClient = exchange.getResponseBody();

            //Check if the results is already cached
            byte[] clientRequestBytes = isClient.readAllBytes();
            int hash = Arrays.hashCode(clientRequestBytes);
            String cacheResult = cache.get(hash);

            this.logger.fine("Client Request: " + new String(clientRequestBytes));

            if(cacheResult != null) {
                //Send back
                //Do resposne headerrs
                //Do cahce thing
                //Send Results back to the client
               // exchange.getRequestHeaders()
                this.logger.fine("Sending back a cache result: " + cacheResult);
                if(cacheResult.contains("Exception")){
                    exchange.sendResponseHeaders(400, cacheResult.length()); //SEND THIS if compile returns an error for the header
                }
                else{
                    exchange.sendResponseHeaders(200, cacheResult.length());
                }
                osClient.write(cacheResult.getBytes());
                osClient.flush();
                osClient.close();
            }
            else {
                //Store the request
                requestMap.put(requestId, new String(clientRequestBytes));

                //Connect to the RoundRobin Leader and get the results
                if(server.peerServer.isPeerDead(leaderAddress)){
                    //This is a blocking method that waits for the new leader
                    server.leaderTCPPort = server.peerServer.getLeaderUDPPort()+2;
                    server.leaderAddress = new InetSocketAddress("localhost", server.peerServer.getLeaderUDPPort()+2);
                }

                Socket socket = new Socket("localhost", SimpleHandler.leaderTCPPort);
                this.logger.fine("Created a new socket on port: " + socket.getPort());

                InputStream isMaster = socket.getInputStream();
                OutputStream osMaster = socket.getOutputStream();

                long requestId = generateRequestID();
                byte[] requestWithId = this.addRequestIdToMessage(requestId,clientRequestBytes);
                osMaster.write(requestWithId);
                osMaster.flush();

                //Store the request sent
              //  requestMap.put(requestId, new String(requestWithId));

                this.logger.fine("Just wrote to the master on TCP port: " + SimpleHandler.leaderTCPPort);


                byte[] masterResultBytes = Util.readAllBytesFromNetwork(isMaster);
                //byte[] masterResultBytes = new byte[2048];

                this.logger.fine("Just read in the master response: " + new String(masterResultBytes));

              //  this.logger.fine("Just interrupted the tcp server");

                String response = new String(masterResultBytes);

              //  this.logger.fine("Client Response: " + response);

                //Cache the response for next time
                SimpleHandler.cache.put(hash, response);

                //MUST ENSURE THAT DEAD LEADER STUFF IGNORED


                if(server.peerServer.isPeerDead(leaderAddress)){
                    //This is a blocking method that waits for the new leader
                    server.leaderTCPPort = server.peerServer.getLeaderUDPPort()+2;
                    server.leaderAddress = new InetSocketAddress("localhost", server.peerServer.getLeaderUDPPort()+2);

                    //Resend the request
                    socket = new Socket("localhost", SimpleHandler.leaderTCPPort);
                    this.logger.fine("Created a new socket on port: " + socket.getPort());

                    isMaster = socket.getInputStream();
                    osMaster = socket.getOutputStream();

                    requestId = generateRequestID();
                    requestWithId = this.addRequestIdToMessage(requestId,clientRequestBytes);
                    osMaster.write(requestWithId);
                    osMaster.flush();

                    //Store the request sent
                    //  requestMap.put(requestId, new String(requestWithId));

                    this.logger.fine("Just wrote to the master on TCP port: " + SimpleHandler.leaderTCPPort);


                    masterResultBytes = Util.readAllBytesFromNetwork(isMaster);
                    //byte[] masterResultBytes = new byte[2048];

                    this.logger.fine("Just read in the master response: " + new String(masterResultBytes));

                    //  this.logger.fine("Just interrupted the tcp server");

                    response = new String(masterResultBytes);

                    //  this.logger.fine("Client Response: " + response);

                    //Cache the response for next time
                    SimpleHandler.cache.put(hash, response);
                }
                //Got a succesful result
                requestMap.remove(requestId);

                //Send Results back to the client
                if(response.contains("Exception")){
                    exchange.sendResponseHeaders(400, response.length()); //SEND THIS if compile returns an error for the header
                }
                else{
                    exchange.sendResponseHeaders(200, response.length());
                }
                osClient.write(response.getBytes());
                osClient.flush();
                osClient.close();
            }

        }
        private byte[] addRequestIdToMessage(long requestId, byte[] messageContents){
            ByteBuffer newContents = ByteBuffer.allocate(messageContents.length + 8);
            newContents.put(messageContents);
            newContents.putLong(requestId);
            newContents.flip();
            return newContents.array();
        }
        private synchronized long generateRequestID(){
            return this.requestId++;
        }
    }
}
