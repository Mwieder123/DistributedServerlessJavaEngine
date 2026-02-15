package edu.yu.cs.com3800.stage5;

import edu.yu.cs.com3800.Message;
import edu.yu.cs.com3800.Util;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.logging.Logger;

public class RoundRobinLeader extends Thread{
    private LinkedBlockingQueue<Message> incomingMessages;
    private LinkedBlockingQueue<OutputStream> clientOutputStreams;
    private ArrayList<InetSocketAddress> workers;
    private PeerServerImpl peerServer;
    private long requestId;
    private Logger logger;

    private int workerIndex = 0;
    private HashMap<Long, OutputStream> requestsToClients;
    private HashMap<Long, String> cachedResponses;
    private HashMap<InetSocketAddress, List<Message>> workersToMessages;
    private ThreadPoolExecutor executor;



    public RoundRobinLeader(PeerServerImpl peer, LinkedBlockingQueue<Message> incomingMessages, LinkedBlockingQueue<OutputStream> clientOutputStreams , ArrayList<InetSocketAddress> workers, Logger logger) {
        this.incomingMessages = incomingMessages;
        this.clientOutputStreams = clientOutputStreams;
        this.workers = workers;
        this.requestsToClients = new HashMap<>();
        this.workersToMessages = new HashMap<>();
        this.cachedResponses = new HashMap<>();

        for(InetSocketAddress worker : workers) {
            workersToMessages.put(worker,new ArrayList<>());
        }

        this.peerServer = peer;
        this.logger = logger;
    }

    @Override
    public void run() {
        //make A thread Pool that runs TCPServer instances
        this.executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors()*2);

        this.logger.fine("About to check for cached responses");
//        //Check if any cached results
        // THIS WAY IS TOO SLOW
//        for(InetSocketAddress worker : workers) {
//            Socket socket = null;
//            InputStream workerIs;
//            OutputStream workerOs;
//            try {
//                socket = new Socket("localhost", worker.getPort());
//                workerIs = socket.getInputStream();
//                workerOs = socket.getOutputStream();
//
//                workerOs.write("Collecting Caches".getBytes());
//                byte[] resultBytes = Util.readAllBytesFromNetwork(workerIs);
//
//                this.logger.fine("Right before closing");
//                workerIs.close();
//                workerOs.close();
//                this.logger.fine("Right after closing");
//
//                Map<Long, String> workerCachedResponses = getCachedResponses(resultBytes);
//                this.cachedResponses.putAll(workerCachedResponses);
//
//            } catch (IOException e) {
//                this.logger.fine("Exception thrwon");
//                throw new RuntimeException(e);
//            }
//        }
        this.logger.fine("Past check for cached responses");

        //Iterate through workers
        while(!isInterrupted()) {
            Message msg;
            OutputStream os;
            try {
                msg = incomingMessages.take();
                os = clientOutputStreams.take();

            } catch (InterruptedException e) {
                this.logger.severe("Exiting RoundRobinLeader.run");
                this.interrupt();
                continue;
            }
            this.logger.fine("Got a message from client: " + new String(msg.getMessageContents()) + "with requestId: " + msg.getRequestID());

            //Store the client OS for this request
            long requestId = msg.getRequestID();
            this.requestsToClients.put(requestId, os);

            if(this.cachedResponses.containsKey(requestId)) {
                try {
                    os.write(this.cachedResponses.get(requestId).getBytes());
                    os.flush();
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                logger.fine("Just sent back Cached result to the client");


                this.requestsToClients.remove(requestId);
                continue;
            }

            //Store which worker is doing it
            InetSocketAddress chosenWorker = this.workers.get(this.getAndIncWorkerIndex());

            while(this.peerServer.isPeerDead(chosenWorker)) {
                //Ensure a dead server is not chosen for work
                chosenWorker = this.workers.get(this.getAndIncWorkerIndex());
            }

            this.workersToMessages.get(chosenWorker).add(msg);

            //Submit the task
            this.executor.submit(new Task(this, msg,os, chosenWorker.getPort()+2, chosenWorker));
        }

    }

    class Task implements Runnable{
        Message msg;
        int workerPort;
        InetSocketAddress workerAddress;
        OutputStream clientOS;
        RoundRobinLeader leader;
        public Task(RoundRobinLeader leader, Message message, OutputStream clientOS,int workerPort, InetSocketAddress workerAddress) {
            this.msg = message;
            this.clientOS = clientOS;
            this.workerPort = workerPort;
            this.workerAddress = workerAddress;
            this.leader = leader;
        }

        @Override
        public void run() {
            Socket socket;
            InputStream workerIs;
            OutputStream workerOs;

            try {
                logger.fine("Going to connect on port " + (this.workerPort));
                socket = new Socket("localhost", this.workerPort);
                workerIs = socket.getInputStream();
                workerOs = socket.getOutputStream();

                if(this.leader.peerServer.isPeerDead(this.workerAddress)) {
                    //Don't send the message to a dead worker
                    return;
                }
                workerOs.write(this.msg.getMessageContents());
                workerOs.flush();
                logger.fine("Wrote a message to worker: " + new String(this.msg.getMessageContents()));

                byte[] resultBytes = Util.readAllBytesFromNetwork(workerIs);
              //  byte[] newArray = Arrays.copyOfRange(resultBytes, 0, resultBytes.length - 8);

                String result = new String(resultBytes);

                logger.fine("The result of the compile is: " + result);

                if(this.leader.peerServer.isPeerDead(this.workerAddress)) {
                    //Don't return the result of a dead worker
                    return;
                }
                this.clientOS.write(result.getBytes());
                this.clientOS.flush();
                logger.fine("Just sent back result to the client");

                this.leader.postProcessRequest(msg, msg.getRequestID(), this.workerAddress);

                //Close resources
                workerIs.close();
                workerOs.close();

                //Need to remove this message from client requests and the worker message list
            } catch (IOException e) {
                throw new RuntimeException(e);
            }

        }
    }

    public void reportDeadFollower(InetSocketAddress serverAddress){
        //MAY HAVE TO SYNCH THIS METHOD

        //remove peer from worker list
        this.workers.remove(serverAddress);
        //get request sent to this worker and reassign it to a different worker
        for(Message m : this.workersToMessages.get(serverAddress)){
            reassignTask(m);
        }
    }

    public void postProcessRequest(Message msg, long requestId, InetSocketAddress worker){
        this.requestsToClients.remove(requestId);
        this.workersToMessages.get(worker).remove(msg);
    }

    private void reassignTask(Message m){
        //Do reassign task logic
        InetSocketAddress chosenWorker = this.workers.get(this.getAndIncWorkerIndex());
        this.executor.submit(new Task(this, m,this.requestsToClients.get(m.getRequestID()), chosenWorker.getPort()+2, chosenWorker));
    }

    private void startUpAsNewLeader(){
        //get the new messages
    }

    private synchronized int getAndIncWorkerIndex() {
        return workerIndex++%workers.size();
    }

    private Map<Long, String> getCachedResponses(byte[] cachedResponsesBytes) {
        Map<Long, String> cachedMap = new HashMap<>();
        ByteBuffer buffer = ByteBuffer.wrap(cachedResponsesBytes);

        while(buffer.hasRemaining()) {
            long requestId = buffer.getLong();
            int stringSize = buffer.getInt();
            byte[] stringBytes = new byte[stringSize];
            buffer.get(stringBytes);
            String response = new String(stringBytes);
            cachedMap.put(requestId, response);
        }

        return cachedMap;
    }
}