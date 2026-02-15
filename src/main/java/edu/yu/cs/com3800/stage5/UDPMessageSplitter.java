package edu.yu.cs.com3800.stage5;

import edu.yu.cs.com3800.*;

import java.io.IOException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;

public class UDPMessageSplitter extends Thread implements LoggingServer{
    private LinkedBlockingQueue<Message> incomingMessages;
    private LinkedBlockingQueue<Message> electionMessages;
    private LinkedBlockingQueue<Message> gossipMessages;
    private int myPort;
    private Logger logger;

    public UDPMessageSplitter(LinkedBlockingQueue<Message> incomingMessages, LinkedBlockingQueue<Message> electionMessages, LinkedBlockingQueue<Message> gossipMessages, int myPort) throws IOException {
        this.incomingMessages = incomingMessages;
        this.electionMessages = electionMessages;
        this.gossipMessages = gossipMessages;
        this.logger = initializeLogging(UDPMessageSplitter.class.getCanonicalName() + "-on-port-" + this.myPort);
    }

    @Override
    public void run() {
        while(!isInterrupted()) {
            Message m = null;
            try {
                m = this.incomingMessages.take();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            this.logger.fine("Got a message: " + m.toString());

            if(m.getMessageType() == Message.MessageType.GOSSIP){
                this.logger.fine("It was a gossip message");
                gossipMessages.offer(m);
            }
            else if(m.getMessageType() == Message.MessageType.ELECTION){
                this.logger.fine("It was an election message");
                electionMessages.offer(m);
            }

        }
    }
}
