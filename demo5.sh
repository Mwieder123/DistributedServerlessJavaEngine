#!/bin/bash

#Step 1 - Run The Maven Test
echo "Starting Maven Testing"
mvn clean package

echo ""

#Step 2 - Start up 7 peers and a Gateway Peer
echo "Starting Up the Servers"
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CreateAndRunServer 1 8010 2 8020 3 8030 4 8040 5 8050 6 8060 7 8070 10 8090 &
server1PID=$!
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CreateAndRunServer 2 8020 1 8010 3 8030 4 8040 5 8050 6 8060 7 8070 10 8090 &
server2PID=$!
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CreateAndRunServer 3 8030 1 8010 2 8020 4 8040 5 8050 6 8060 7 8070 10 8090 &
server3PID=$!
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CreateAndRunServer 4 8040 1 8010 2 8020 3 8030 5 8050 6 8060 7 8070 10 8090 &
server4PID=$!
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CreateAndRunServer 5 8050 1 8010 2 8020 3 8030 4 8040 6 8060 7 8070 10 8090 &
server5PID=$!
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CreateAndRunServer 6 8060 1 8010 2 8020 3 8030 4 8040 5 8050 7 8070 10 8090 &
server6PID=$!
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CreateAndRunServer 7 8070 1 8010 2 8020 3 8030 4 8040 5 8050 6 8060 10 8090 &
server7PID=$!
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CreateAndRunServer 10 8090 1 8010 2 8020 3 8030 4 8040 5 8050 6 8060 7 8070 &
server10PID=$!

echo ""

#Step #3 - Check Leader Status
echo "Checking Leader Status"
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CheckLeaderStatus

echo ""

#Step #4 - Send 9 Client Requests
echo "Sending 9 Client Requests"
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.SendRequests 9

echo ""

#Step 5 - Kill a Follower
echo "Killing Server 1"
kill -9 $server1PID

echo ""

echo "Waiting For Fail Time To Elapse"
sleep 45
echo "Checking Leader Status"
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CheckLeaderStatus

#Step 6 - Kill The Leader
echo "Killing The Leader"
kill -9 $server7PID

sleep 1

echo "Sending 9 Requests In The Background"
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.SendRequests 9 &
requestsPID=$!

echo ""
echo "Waiting For Fail Time To Elapse"
sleep 50
#Step #7 - Check Leader Status
echo ""

echo "Checking New Leader Status"
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.CheckLeaderStatus

wait $requestsPID

echo ""
#Step #8 - Send One More Request
echo "Sending One Final Request In The Foreground"
java -cp target/stage5-1.0-SNAPSHOT.jar edu.yu.cs.com3800.SendRequests 1

echo ""

#Step #9 - List File Paths For Each Node (Have To do this)
echo "Printing Out Log File Paths"

echo "LogFiles For Verbose and Summary Logging Can Be Found in
logs*/edu.yu.cs.com3800.stage5.GossipHandler-on-port-X-Log.txt
and logs*/edu.yu.cs.com3800.stage5.GossipSender-on-port-X-Log.txt"

echo ""

#Step #10 - Shutdown All Nodes
echo "Shutting Down All Nodes"
kill -9 $server2PID
kill -9 $server3PID
kill -9 $server4PID
kill -9 $server5PID
kill -9 $server6PID
kill -9 $server10PID










