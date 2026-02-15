package edu.yu.cs.com3800;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

public class CheckLeaderStatus {
    public static void main(String[] args) throws IOException, InterruptedException {
        HttpClient client = HttpClient.newBuilder().build();
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://" + "localhost" + ":" + 8888 + "/LeaderRequest"))
                .GET()
                .build();

        HttpResponse<byte[]> response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
        byte[] body = response.body();

        //No Leader
        String bodyString = new String(body);
        if(bodyString.equals("No Current Leader")){
            System.out.println("No Current Leader");
            return;
        }

        //Yes leader
        Map<Long, Boolean> peers = buildPeerMap(body);

        Long gatewayId = 10L;

        for(Long serverId : peers.keySet()){
            if(gatewayId.equals(serverId)){
                System.out.printf("Server %d: %s%n", serverId, "Gateway");
            }
            else{
                String status = peers.get(serverId) ? "Leader" : "Follower";
                System.out.printf("Server %d: %s%n", serverId, status);
            }
        }
    }

    public static Map<Long, Boolean> buildPeerMap(byte[] messageContents) {
        Map<Long, Boolean> peers = new HashMap<>();
        ByteBuffer buffer = ByteBuffer.wrap(messageContents);

        while(buffer.hasRemaining()) {
            Long serverId = buffer.getLong();
            int port = buffer.getInt();
            byte[] byteArr = new byte[1];
            buffer.get(byteArr);
            boolean isLeader = byteArr[0] == 1;

            peers.put(serverId, isLeader);
        }
        return peers;
    }
}
