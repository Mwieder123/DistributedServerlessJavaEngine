package edu.yu.cs.com3800;

import com.sun.source.util.JavacTask;
import edu.yu.cs.com3800.stage5.GatewayServer;
import edu.yu.cs.com3800.stage5.PeerServerImpl;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static java.lang.Thread.sleep;

public class CreateAndRunServer {
    public static void main(String[] args) throws IOException, InterruptedException {
        long myServerId = Long.parseLong(args[0]);
        int myPort = Integer.parseInt(args[1]);

        ConcurrentHashMap<Long, InetSocketAddress> peerIDtoAddress = new ConcurrentHashMap<>(8);

        for(int i = 2; i < args.length; i+=2) {
            long peerId = Long.parseLong(args[i]);
            int peerPort = Integer.parseInt(args[i+1]);
            InetSocketAddress add = new InetSocketAddress("localhost", peerPort);
            peerIDtoAddress.put(peerId, add);
        }
        if(myServerId == 10L){
            //I'm the gateway
            GatewayServer gs = new GatewayServer(8888, myPort, 0L, myServerId, peerIDtoAddress, 1);
            gs.start();
        }
        else{
            PeerServerImpl server = new PeerServerImpl(myPort, 0, myServerId, peerIDtoAddress, 10L, 1);
            server.start();
        }
    }
}
