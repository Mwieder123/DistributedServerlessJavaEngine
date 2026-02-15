package edu.yu.cs.com3800;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.ArrayList;

public class SendRequests {
    public static void main(String[] args) throws IOException, InterruptedException {
        String validClass = "package edu.yu.cs.fall2019.com3800.stage1;\n\npublic class HelloWorld\n{\n    public String run()\n    {\n        return \"Hello world!\";\n    }\n}\n";
        int numberOfRequests = Integer.parseInt(args[0]);

        HttpRequest[] requests = new HttpRequest[numberOfRequests];
        HttpClient client = HttpClient.newBuilder().build();

        for(int i = 0; i < numberOfRequests; i++){
            requests[i] = HttpRequest.newBuilder()
                    .uri(URI.create("http://" + "localhost" + ":" + 8888 + "/compileandrun"))
                    .header("Content-Type", "text/x-java-source")
                    .POST(HttpRequest.BodyPublishers.ofString(validClass.replace("world!", "world! from code version" + i)))
                    .build();
        }
        List<HttpResponse<String>> responses = new ArrayList<>();

        for (HttpRequest request : requests) {
            responses.add(client.send(request, HttpResponse.BodyHandlers.ofString()));
        }

        for(int i = 0; i < numberOfRequests; i++){
            System.out.printf("Request #%d: ", i);
            System.out.println(validClass.replace("world!", "world! from code version" + i));
            System.out.printf("Response #%d: ", i);
            System.out.println(responses.get(i).body());
        }
    }
}
