package edu.yu.cs.com3800;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;

public class TCPServer extends Thread implements LoggingServer{
    private ServerSocket serverSocket;
    private Logger logger;
    private LinkedBlockingQueue<Message> leaderMessages;
    private LinkedBlockingQueue<OutputStream> clientOutputStreams;


    public TCPServer(int port, LinkedBlockingQueue<Message> leaderMessages, LinkedBlockingQueue<OutputStream> clientOutputStreams) throws IOException {
        this.serverSocket = new ServerSocket(port);
        this.leaderMessages = leaderMessages;
        this.clientOutputStreams = clientOutputStreams;
        this.logger = initializeLogging(TCPServer.class.getCanonicalName());
    }

    public void run(){
        while(!this.isInterrupted()){
            Socket client;
            InputStream isClient;
            OutputStream osClient;
            byte[] messageContents;

            this.logger.fine("Started Up the TCPServer on port: " + this.serverSocket.getLocalPort());

            try {
               // this.logger.fine("Trying to connect to server socket");
                client = serverSocket.accept();
                this.logger.fine("Connected to server socket which is on port: " + client.getPort());
                isClient = client.getInputStream();
              //  this.logger.fine("Got input stream from client of: " );
                osClient = client.getOutputStream();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }

          //  this.logger.fine("Trying to read all bytes");
            messageContents = Util.readAllBytes(isClient);

            long requestId;
            byte[] newArray;
            //remove and strore the requestId from the byte array

            if(messageContents.length > 0){
                requestId = ByteBuffer.wrap(Arrays.copyOfRange(messageContents,messageContents.length - 8, messageContents.length)).getLong();
                newArray = Arrays.copyOfRange(messageContents, 0, messageContents.length - 8);
            }
            else{
                requestId = -1;
                newArray = messageContents;
            }


            this.logger.fine("Received message through TCP from Client: " + new String(newArray) + "with requesId: " + requestId);

            Message message = new Message(Message.MessageType.WORK, messageContents, client.getInetAddress().getHostAddress(), client.getPort(), serverSocket.getInetAddress().getHostAddress(), serverSocket.getLocalPort(), requestId);
            synchronized (this){
                this.leaderMessages.offer(message);
                this.clientOutputStreams.offer(osClient);
            }
            this.logger.fine("Made the message and offered it to the master's queue");
        }
    }
}
