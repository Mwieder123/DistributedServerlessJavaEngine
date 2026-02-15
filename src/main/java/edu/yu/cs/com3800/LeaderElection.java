package edu.yu.cs.com3800;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Level;
import java.util.logging.Logger;

/**We are implemeting a simplfied version of the election algorithm. For the complete version which covers all possible scenarios, see https://github.com/apache/zookeeper/blob/90f8d835e065ea12dddd8ed9ca20872a4412c78a/zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FastLeaderElection.java#L913
 */
public class LeaderElection {
    //Make edits that account for observer present
    PeerServer peerServer;
    LinkedBlockingQueue<Message> incomingMessages;
    Logger logger;
    private int currentWait = 100;
    private int currentTry = 1;

    private Vote currentLeader;
    /**
     * time to wait once we believe we've reached the end of leader election.
     */
    private final static int finalizeWait = 3200;

    /**
     * Upper bound on the amount of time between two consecutive notification checks.
     * This impacts the amount of time to get the system up again after long partitions. Currently 30 seconds.
     */
    private final static int maxNotificationInterval = 30000;

    public LeaderElection(PeerServer server, LinkedBlockingQueue<Message> incomingMessages, Logger logger) {
        this.peerServer = server;
        this.incomingMessages = incomingMessages;
        this.logger = logger;
        //this.currentLeader = new Vote(server.getServerId(), server.getPeerEpoch());
        this.currentLeader = null;
    }

    /**
     * Note that the logic in the comments below does NOT cover every last "technical" detail you will need to address to implement the election algorithm.
     * How you store all the relevant state, etc., are details you will need to work out.
     * @return the elected leader
     */
    public synchronized Vote lookForLeader() {
        try {
            ElectionNotification thisNotification = null;
            byte[] byteNotification;
            Map<Long, ElectionNotification> votes = new HashMap<>();

            if(this.peerServer.getPeerState() != PeerServer.ServerState.OBSERVER){
                //send initial notifications to get things started
                if(this.currentLeader == null){
                    this.currentLeader = new Vote(this.peerServer.getServerId(), this.peerServer.getPeerEpoch());
                }
                thisNotification = new ElectionNotification(this.currentLeader.getProposedLeaderID(), this.peerServer.getPeerState(), this.peerServer.getServerId(), this.peerServer.getPeerEpoch());
            }
            else{
                //Create thisNotification for an observer
                if(this.currentLeader == null){
                    thisNotification = new ElectionNotification(this.peerServer.getServerId(), this.peerServer.getPeerState(), this.peerServer.getServerId(), this.peerServer.getPeerEpoch());
                }
                else{
                    thisNotification = new ElectionNotification(this.currentLeader.getProposedLeaderID(), this.peerServer.getPeerState(), this.peerServer.getServerId(), this.peerServer.getPeerEpoch());
                }

            }
            byteNotification = buildMsgContent(thisNotification);
            this.peerServer.sendBroadcast(Message.MessageType.ELECTION, byteNotification);
            votes.put(this.peerServer.getServerId(), thisNotification);

            //Loop in which we exchange notifications with other servers until we find a leader
            while(true){
                //Remove next notification from queue
                Message nextNotification = this.incomingMessages.poll();
                this.logger.fine("New Notification Received");

                //If no notifications received...
                if(nextNotification == null){
                    this.logger.fine("Notification was null");
                    //...resend notifications to prompt a reply from others

                    //ADD IF STATEMENTS TO BELOW STATEMENT TO MATCH ABOVE
                    //thisNotification = new ElectionNotification(this.currentLeader.getProposedLeaderID(), this.peerServer.getPeerState(), this.peerServer.getServerId(), this.peerServer.getPeerEpoch());
                    if(this.currentLeader == null){
                        thisNotification = new ElectionNotification(this.peerServer.getServerId(), this.peerServer.getPeerState(), this.peerServer.getServerId(), this.peerServer.getPeerEpoch());
                    }
                    else{
                        thisNotification = new ElectionNotification(this.currentLeader.getProposedLeaderID(), this.peerServer.getPeerState(), this.peerServer.getServerId(), this.peerServer.getPeerEpoch());
                    }

                    byteNotification = buildMsgContent(thisNotification);
                    this.peerServer.sendBroadcast(Message.MessageType.ELECTION, byteNotification);
                    this.logger.fine("Sent broadcast since null notification");
                    //...use exponential back-off when notifications not received but no longer than maxNotificationInterval...
                    int timeToWait = (int) (this.currentWait * (Math.pow(2, this.currentTry++)));
                    this.currentWait = timeToWait;
                    if(currentWait > maxNotificationInterval){
                        //This is the new leader as it's the only machine
                        logger.fine("Greater than the max time waiting so short-circuited");
                        return acceptElectionWinner(thisNotification);
                    }

                    logger.fine("Null Notification - going to sleep time number  " + currentTry);
                    Thread.sleep(this.currentWait);
                    continue;
                }
                //Reset the exponential back off
                this.currentWait = 100;
                this.currentTry = 1;

                //If we did get a message...
                ElectionNotification newNotification = getNotificationFromMessage(nextNotification);
                //...if it's for an earlier epoch, or from an observer, ignore it.
                if(newNotification.getPeerEpoch() < this.peerServer.getPeerEpoch() || newNotification.getState() == PeerServer.ServerState.OBSERVER){
                    continue;
                }

                this.logger.fine("The New Notification is: " + newNotification + " from server " + newNotification.getSenderID());

                //...if the received message has a vote for a leader which supersedes mine, change my vote (and send notifications to all other voters about my new vote).
                if(supersedesCurrentVote(newNotification.getProposedLeaderID(), newNotification.getPeerEpoch())){
                    this.currentLeader = new Vote(newNotification.getProposedLeaderID(), newNotification.getPeerEpoch());
                    thisNotification = new ElectionNotification(newNotification.getProposedLeaderID(), this.peerServer.getPeerState(), this.peerServer.getServerId(), this.peerServer.getPeerEpoch());
                    byte[] byteNotificationUpdated = buildMsgContent(thisNotification);
                    this.peerServer.sendBroadcast(Message.MessageType.ELECTION, byteNotificationUpdated);
                    //update my vote in the votes map
                    votes.put(this.peerServer.getServerId(), newNotification);
                }
                //(Be sure to keep track of the votes I received and who I received them from.)
                votes.put(newNotification.getSenderID(), newNotification);

                //If I have enough votes to declare my currently proposed leader as the leader...
                if(haveEnoughVotes(votes, this.currentLeader)){
                    this.logger.fine("Have enough votes");
                    //..do a last check to see if there are any new votes for a higher ranked possible leader. If there are, continue in my election "while" loop.
                    Thread.sleep(finalizeWait);


                    PeerServer.ServerState state;

                    if(this.peerServer.getPeerState() == PeerServer.ServerState.OBSERVER){
                        state = PeerServer.ServerState.OBSERVER;
                    }
                    else if (thisNotification.getProposedLeaderID() == this.peerServer.getServerId()){
                        state = PeerServer.ServerState.LEADING;
                    }
                    else{
                        state = PeerServer.ServerState.FOLLOWING;
                    }

                    ElectionNotification winner = new ElectionNotification(thisNotification.getProposedLeaderID(), state, this.peerServer.getServerId(), this.peerServer.getPeerEpoch());

                    if(this.incomingMessages.isEmpty()){
                        //If there are no new relevant message from the reception queue, set my own state to either LEADING or FOLLOWING and RETURN the elected leader.
                        this.peerServer.sendBroadcast(Message.MessageType.ELECTION, buildMsgContent(winner));
                        this.logger.fine("Broadcast Message After A Winner\n Message is " + winner);
                        return acceptElectionWinner(winner);
                    }
                    else {
                        Message newMessage = this.incomingMessages.poll();
                        ElectionNotification newNot = getNotificationFromMessage(newMessage);
                        if(!supersedesCurrentVote(newNot.getProposedLeaderID(), newNot.getPeerEpoch())){
                            this.peerServer.sendBroadcast(Message.MessageType.ELECTION, buildMsgContent(winner));
                            this.logger.fine("Broadcast Message After A Winner\n Message is " + winner);
                            return acceptElectionWinner(winner);
                        }
                    }
                }
            }
        }
        catch (Exception e) {
            this.logger.log(Level.SEVERE,"Exception occurred during election; election canceled",e);
        }
        return null;
    }

    private Vote acceptElectionWinner(ElectionNotification n) {
        //set my state to either LEADING or FOLLOWING
        //clear out the incoming queue before returning
        this.logger.fine("Accepted Election");
        long newLeaderId = n.getProposedLeaderID();
        long newLeaderEpoch = n.getPeerEpoch();
        Vote newLeader = new Vote(newLeaderId, newLeaderEpoch);

        try {
            this.peerServer.setCurrentLeader(newLeader);
            this.logger.fine("Just set my new Leader");
        }catch (Exception e) {
            this.logger.log(Level.SEVERE,"Exception occurred during election",e);
        }

        //Don't change server from being observer
        if(this.peerServer.getPeerState() == PeerServer.ServerState.OBSERVER){
            return newLeader;
        }

        if(this.peerServer.getServerId() == newLeaderId){
            this.peerServer.setPeerState(PeerServer.ServerState.LEADING);
            System.out.printf("Node %d is switching from Looker To Leader", this.peerServer.getServerId());
            this.logger.fine(String.format("Node %d is switching from Looker To Leader", this.peerServer.getServerId()));
        }
        else {
            this.peerServer.setPeerState(PeerServer.ServerState.FOLLOWING);
            System.out.printf("Node %d is switching from Looker To Follower", this.peerServer.getServerId());
            this.logger.fine(String.format("Node %d is switching from Looker To Follower", this.peerServer.getServerId()));
        }
        this.incomingMessages.clear();

        return newLeader;
    }

    /*
     * We return true if one of the following two cases hold:
     * 1- New epoch is higher
     * 2- New epoch is the same as current epoch, but server id is higher.
     */
    protected boolean supersedesCurrentVote(long newId, long newEpoch) {
        Vote currentVote = this.currentLeader;
        if(currentVote == null){
            //Not curently voting for anyone
            return true;
        }
        long currentEpoch = currentVote.getPeerEpoch();
        long currentLeader = currentVote.getProposedLeaderID();
        return (newEpoch > currentEpoch) || ((newEpoch == currentEpoch) && (newId > currentLeader));
    }

    /**
     * Termination predicate. Given a set of votes, determines if we have sufficient support for the proposal to declare the end of the election round.
     * Who voted for who isn't relevant, we only care that each server has one current vote.
     */
    protected boolean haveEnoughVotes(Map<Long, ElectionNotification> votes, Vote proposal) {
        //getQuorumSize() already discounts the observers present in the system
        int countNeeded = this.peerServer.getQuorumSize();
        int currentCount = 0;

        if(countNeeded > votes.size()){
            return false;
        }

        for(ElectionNotification n : votes.values()){
            if(n.getPeerEpoch() == proposal.getPeerEpoch() && n.getProposedLeaderID() == proposal.getProposedLeaderID()){
                currentCount++;
            }
            if(currentCount >= countNeeded){
                return true;
            }
        }
        return false;
    }

    public static ElectionNotification getNotificationFromMessage(Message msg){
        ByteBuffer bytesMessage = ByteBuffer.wrap(msg.getMessageContents());
        long leader = bytesMessage.getLong();
        char stateChar = bytesMessage.getChar();
        long senderID = bytesMessage.getLong();
        long peerEpoch = bytesMessage.getLong();

        return new ElectionNotification(leader, PeerServer.ServerState.getServerState(stateChar), senderID, peerEpoch);
    }

    public static byte[] buildMsgContent(ElectionNotification notification) {
        ByteBuffer contentsBuffer = ByteBuffer.wrap(new byte[26]);
        contentsBuffer.putLong(notification.getProposedLeaderID());
        contentsBuffer.putChar(notification.getState().getChar());
        contentsBuffer.putLong(notification.getSenderID());
        contentsBuffer.putLong(notification.getPeerEpoch());

        return contentsBuffer.array();
    }
}