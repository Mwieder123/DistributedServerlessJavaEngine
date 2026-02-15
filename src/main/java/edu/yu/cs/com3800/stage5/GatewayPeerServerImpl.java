package edu.yu.cs.com3800.stage5;

import edu.yu.cs.com3800.Vote;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;

public class GatewayPeerServerImpl extends PeerServerImpl{

    public GatewayPeerServerImpl(int udpPort, long peerEpoch, Long serverId, Map<Long, InetSocketAddress> peerIDtoAddress, Long gatewayID, int numberOfObservers) throws IOException {
        super(udpPort, peerEpoch, serverId, peerIDtoAddress, gatewayID, numberOfObservers);
    }

    @Override
    public void run() {
        super.run();
    }

    public int getLeaderUDPPort(){
        Vote curr = this.getCurrentLeader();
        while(curr == null){
            curr = this.getCurrentLeader();
        }

        long leaderId = curr.getProposedLeaderID();
        return this.getPeerByID(leaderId).getPort();
    }
    public Long getLeaderID(){
        Vote curr = this.getCurrentLeader();
//        while(curr == null){
//            curr = this.getCurrentLeader();
//        }
        if(curr == null){
            return null;
        }

        return curr.getProposedLeaderID();
    }
}
