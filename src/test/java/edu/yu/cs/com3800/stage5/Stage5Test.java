package edu.yu.cs.com3800.stage5;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.concurrent.ConcurrentHashMap;

import static java.lang.Thread.sleep;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

//for /d %D in (log*) do rmdir /s /q "%D"  - script to delete log files

public class Stage5Test {
    private String validClass = "package edu.yu.cs.fall2019.com3800.stage1;\n\npublic class HelloWorld\n{\n    public String run()\n    {\n        return \"Hello world!\";\n    }\n}\n";

    @Test
    public void test() throws IOException, InterruptedException {
        int[] ports = {8010, 8020, 8030, 8040, 8050, 8060, 8070, 8080, 8090};
    //    int[] ports = {8010, 8020, 8090};
        ConcurrentHashMap<Long, InetSocketAddress> peerIDtoAddress = new ConcurrentHashMap<>(8);
        for (int i = 0; i < ports.length-1; i++) {
            peerIDtoAddress.put(Integer.valueOf(i).longValue(), new InetSocketAddress("localhost", ports[i]));
        }
        peerIDtoAddress.put(10L, new InetSocketAddress("localhost", 8090));
        GatewayServer gs = new GatewayServer(8888, 8090, 0L, 10L, new ConcurrentHashMap<>(peerIDtoAddress), 1);

        //create servers
        ArrayList<PeerServerImpl> servers = new ArrayList<>(3);


        //Start the GS Server
        gs.start();

        for(int i = 0; i < ports.length-1; i++) {
            int key = ports[i];
            PeerServerImpl server = new PeerServerImpl(key, 0L, (long)i, new ConcurrentHashMap<>(peerIDtoAddress), 10L, 1);
            servers.add(server);
            server.start();
        }
        //step2.1: wait for servers to get started
        try {
            sleep(10000);
        }
        catch (InterruptedException e) {
        }

        HttpRequest[] requests = new HttpRequest[5];
        HttpClient[] clients = new HttpClient[5];

        //sleep(20000);

        for(int i = 0; i < 5; i++){
            requests[i] = HttpRequest.newBuilder()
                    .uri(URI.create("http://" + "localhost" + ":" + 8888 + "/compileandrun"))
                    .header("Content-Type", "text/x-java-source")
                    .POST(HttpRequest.BodyPublishers.ofString(this.validClass.replace("world!", "world! from code version" + i)))
                    .build();

            clients[i] = HttpClient.newBuilder().build();
        }

        for (int i = 0; i < requests.length; i++) {
            HttpResponse<String> responseLoop = clients[i].send(requests[i], HttpResponse.BodyHandlers.ofString());
            System.out.println(responseLoop.body());
        }

//        servers.getFirst().shutdown();
//
//        System.out.println("Killed the first one");
//        int x = 0;
//        while(true){
//            System.out.println("x is " + x++);
//            sleep(1000);
//        }
    }
    }
