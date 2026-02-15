package edu.yu.cs.com3800.stage5;

import edu.yu.cs.com3800.JavaRunner;
import edu.yu.cs.com3800.Message;
import edu.yu.cs.com3800.Util;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.logging.Logger;

public class JavaRunnerFollower extends Thread{
    private JavaRunner runner;
    private PeerServerImpl peerServer;
    private InetSocketAddress leaderAddress;
    private Logger logger;
    private ServerSocket serverSocket;
    private HashMap<Long, String> responses;

    JavaRunnerFollower(PeerServerImpl peer, InetSocketAddress leaderAddress, Logger logger) throws IOException {
        this.runner = new JavaRunner();
        this.peerServer = peer;
        this.leaderAddress = leaderAddress;
        this.logger = logger;
        this.serverSocket = new ServerSocket(peer.getUdpPort()+2);
        this.responses = new HashMap<>();
    }

    @Override
    public void run(){
        //Thread stuff
        while(!isInterrupted()) {
            Socket masterSocket;
            InputStream masterIs;
            OutputStream masterOs;
            String result;

            try {
              //  this.logger.fine("Trying to connect to server socket on port: " + serverSocket.getLocalPort());
                if(this.peerServer.isPeerDead(this.leaderAddress)){
                    //ensure alive but maybe do this differently
                    interrupt();
                    continue;
                }
                masterSocket = this.serverSocket.accept();
                this.logger.fine("Connected to server socket which is on port: " + masterSocket.getPort());
                masterIs = masterSocket.getInputStream();
             //   this.logger.fine("Got input stream from master of: " );
                masterOs = masterSocket.getOutputStream();
           //     this.logger.fine("Got output stream from master of: " );
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            //byte[] requestBytes = null;
           // long requestId;
           // byte[] newBytes;

            //  this.logger.fine("Got here");
            byte[] requestBytes = Util.readAllBytes(masterIs);
            this.logger.fine("Got request: " + new String(requestBytes));
            // InputStream requestIs = new ByteArrayInputStream(requestBytes);

            if(new String(requestBytes).equals("Collecting Caches")){
                //Send back my cached responses
                byte[] cachedMapBytes = convertCacheMapToByteArray(this.responses);
                try {
                    masterOs.write(cachedMapBytes);
                    masterOs.flush();
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }

                //Clear out the responses
                this.responses.clear();
                this.logger.fine("Sent Cached Responses Map back to the new Master");
                //Continue until the next work message
                continue;
            }
            long requestId;
            byte[] newBytes;

            if(requestBytes.length > 0){
                requestId = ByteBuffer.wrap(Arrays.copyOfRange(requestBytes, requestBytes.length-8, requestBytes.length)).getLong();
                newBytes = Arrays.copyOfRange(requestBytes, 0, requestBytes.length -8);
            }
            else{
                requestId = -1;
                newBytes = requestBytes;
            }


            InputStream requestIs = new ByteArrayInputStream(newBytes);

            try {
                result = runner.compileAndRun(requestIs);
                this.logger.fine("Got a result: " + result);
            } catch (Exception e) {
                //Get Error message from java code
                OutputStream os = new ByteArrayOutputStream();
                PrintStream ps = new PrintStream(os);
                e.printStackTrace(ps);

                //Get the error message
                String errorMessage = "";
                if(e.getMessage() != null){
                    errorMessage = e.getMessage() + "\n";
                }
                //Add stackTrace to the error message
                String errorLog = os.toString();
                errorMessage = errorMessage + errorLog;

                result = errorMessage;
                ps.close();

                this.logger.fine("Compile Error: " + errorMessage);
            }
            //Message m = new Message(Message.MessageType.COMPLETED_WORK, result.getBytes(), this.peerServer.getAddress().getHostName(), this.peerServer.getUdpPort(), masterSocket.getInetAddress().getHostAddress(), masterSocket.getPort(), requestId);
            //Add requestId to message
           // byte[] newArray = addRequestIdToMessage(m.getRequestID(), result.getBytes());

          //  this.logger.fine("Added the request id");
            //queue the message in case of leader failure
            // i do need to know the requestID
          //  this.responses.put();
            this.responses.put(requestId, result);

            //Send Back to the master if it is alive
            try {
                if(this.peerServer.isPeerDead(this.leaderAddress)){
                    //ensure alive but maybe do this differently
                    interrupt();
                    continue;
                }
                masterOs.write(result.getBytes());
                masterOs.flush();
                this.logger.fine("Wrote back to the master");
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            //remove it from queued messages
            //this.messages.remove(m);
            this.responses.remove(requestId);

        }
        this.logger.fine("Was interrupted");
    }

    public void reportDeadLeader(){
        this.leaderAddress = null;
    }
    public HashMap<Long, String> getStoredResults(){
        return this.responses;
    }

    private byte[] convertCacheMapToByteArray(HashMap<Long, String> cacheMap){
                /*
        size of buffer =
        1 long (requestId) = 8 bytes
        1 int (size of string) = 4 bytes
        1 String (response)

        all per request
        so size = 12 * serverSize + (cacheMap.valueSet).toBytes.length
        */
        int valuesLength = 0;

        for(String val : cacheMap.values()){
            valuesLength += val.getBytes().length;
        }

        int bufferSize = 12 * cacheMap.size() + valuesLength;

        ByteBuffer buffer = ByteBuffer.allocate(bufferSize);
        buffer.clear();

        for(Long id : cacheMap.keySet()) {
            buffer.putLong(id);
            byte[] bytes = cacheMap.get(id).getBytes();
            buffer.putInt(bytes.length);
            buffer.put(bytes);
        }
        buffer.flip();

        return buffer.array();
    }
}
