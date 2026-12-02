using System.Collections.Generic;
using System.IO;
using System.Text;
using Unity.Collections;
using Unity.Networking.Transport;
using Unity.Networking.Transport.Utilities;
using UnityEngine;

public class CentralizedClient : MonoBehaviour
{
    [Header("Server Endpoints")]
    public string serverIp = "127.0.0.1";
    public ushort region0Port = 7777;
    public ushort region1Port = 7778;

    [Header("Benchmark Settings")]
    public bool isHeadlessBot = false;
    public int myPlayerId = -1;

    [Header("Map Boundaries")]
    public float maxX = 10f;
    public float maxZ = 10f;

    // =========================================================================
    // SHARED STATIC TRANSPORT LAYER (1 Driver Multiplexing 1,000+ Connections)
    // =========================================================================
    private static NetworkDriver driver;
    private static NetworkPipeline simPipeline;
    private static int lastNetworkFrame = -1;
    private static int activeInstanceCount = 0;
    private static Dictionary<NetworkConnection, CentralizedClient> connToClient = new Dictionary<NetworkConnection, CentralizedClient>();

    // =========================================================================
    // PER-BOT / PER-CAPSULE INSTANCE STATE
    // =========================================================================
    private NetworkConnection serverConn;
    private NetworkConnection pendingConn = default;
    private NetworkConnection retiringConn = default;
    private float retiringConnTime = 0f;

    private uint inputSeq = 0;
    private Vector2 currentPosition;
    private Vector2 botMoveDir;
    private float nextDirectionChangeTime = 0f;

    //private StringBuilder csvLog = new StringBuilder();
    private string logPath;

    private bool connectedToActiveServer = false;
    private int activeRegionIndex;
    private bool handoffInProgress = false;
    private float handoffStartTime = 0f;

    private Renderer renderer;

    // =========================================================================
    // SHARED CLIENT TELEMETRY AGGREGATOR (1 Clean CSV Across All Bots)
    // =========================================================================
    private static StringBuilder sharedCsvLog = new StringBuilder(1024 * 256);
    private static string sharedLogPath;
    private static List<double> rttWindowSamples = new List<double>(8192);
    private static List<double> handoffWindowSamples = new List<double>(1024);
    private static float nextMetricsFlushTime = 1.0f;
    private static bool telemetryInitialized = false;


    void Awake()
    {
        if (!isHeadlessBot)
        {
            renderer = GetComponent<Renderer>();
        }
    }
    void OnEnable()
    {
        if (!telemetryInitialized)
        {
            telemetryInitialized = true;
            sharedLogPath = Path.Combine(Application.persistentDataPath, "centralized_client_metrics.csv");
            File.WriteAllText(sharedLogPath, "Timestamp_s,ActiveBots,RttSamples,MedianRTT_Ms,P95RTT_Ms,P99RTT_Ms,HandoffCount,MedianHandoff_Ms,P99Handoff_Ms\n");
            nextMetricsFlushTime = Time.time + 1.0f;
            Debug.Log($"[CentralizedClient] Logging client RTT metrics to: {sharedLogPath}");
        }


        if (myPlayerId < 0) myPlayerId = Random.Range(1000, 999999);
        float spawnX = Random.Range(-maxX, maxX);
        if (Mathf.Abs(spawnX) < 0.5f) spawnX = (spawnX < 0f) ? -0.5f : 0.5f;
        currentPosition = new Vector2(spawnX, Random.Range(-maxZ, maxZ));
        transform.position = new Vector3(currentPosition.x, 0f, currentPosition.y);

        PickNewBotDirection();
        connectedToActiveServer = false;
        handoffInProgress = false;
        // Initialize the shared static NetworkDriver once when the first client spawns
        activeInstanceCount++;
        if (!driver.IsCreated)
        {
            var settings = new NetworkSettings();
            settings.WithNetworkConfigParameters(
                sendQueueCapacity: 8192,
                receiveQueueCapacity: 8192
            );
           /* settings.WithSimulatorStageParameters(
                maxPacketCount: 32768,
                maxPacketSize: 1400,
                packetDelayMs: 20,
                packetJitterMs: 2
            );*/

            driver = NetworkDriver.Create(settings);
           // simPipeline = driver.CreatePipeline(typeof(SimulatorPipelineStage));
        }

        // Open this capsule's own independent NetworkConnection on the shared driver

            //we just connected to region 0 since there is no region 1 in the centralized paradigm.
            serverConn = driver.Connect(NetworkEndpoint.Parse(serverIp, region0Port));
            activeRegionIndex = 0;
            if (!isHeadlessBot)
            {
                if (renderer != null)
                    renderer.material.color = Color.blue;
            }

        if (serverConn.IsCreated)
            connToClient[serverConn] = this;

        //csvLog.AppendLine("Timestamp,ActiveRegion,PlayerX,PlayerZ,RTT_Ms");
      //  logPath = Path.Combine(Application.persistentDataPath, $"rtt_log_{myPlayerId}.csv");
    }

    void Update()
    {
        if (!driver.IsCreated) return;

        // Pump and drain the shared driver ONCE per frame across all active capsules
        if (lastNetworkFrame != Time.frameCount)
        {
            if (Time.time >= nextMetricsFlushTime)
            {
                FlushClientMetricsWindow();
                nextMetricsFlushTime = Time.time + 1.0f;
            }

            lastNetworkFrame = Time.frameCount;
            driver.ScheduleUpdate().Complete();
            DrainSharedDriverEvents();
        }

        // Recover automatically if a staged handoff ever stalls
        if (handoffInProgress && Time.time - handoffStartTime > 1.0f)
        {
            handoffInProgress = false;
            if (pendingConn.IsCreated)
            {
                connToClient.Remove(pendingConn);
                driver.Disconnect(pendingConn);
                pendingConn = default;
            }
        }

        // Swap staged connection once handshake completes
        if (pendingConn.IsCreated && driver.GetConnectionState(pendingConn) == NetworkConnection.State.Connected)
        {

             // Record how long the staged handoff handshake took
            double handoffMs = (Time.time - handoffStartTime) * 1000.0;
            handoffWindowSamples.Add(handoffMs);
            if (retiringConn.IsCreated)
            {
                connToClient.Remove(retiringConn);
                driver.Disconnect(retiringConn);
            }

            // Notify old server to stop queueing new snapshots into its simulator buffer
            if (serverConn.IsCreated && driver.GetConnectionState(serverConn) == NetworkConnection.State.Connected)
            {
                if (driver.BeginSend(NetworkPipeline.Null, serverConn, out DataStreamWriter uw) >= 0)
                {
                    uw.WriteByte((byte)PacketType.ClientUnregister);
                    driver.EndSend(uw);
                }
            }

            retiringConn = serverConn;
            retiringConnTime = Time.time + 0.06f; // 60ms grace period for old server's simulator buffer to drain

            serverConn = pendingConn;
            pendingConn = default;
            connectedToActiveServer = false;
            handoffInProgress = false;
        }

        // Close retiring socket after in-flight packets finish draining
        if (retiringConn.IsCreated && Time.time >= retiringConnTime)
        {
            connToClient.Remove(retiringConn);
            driver.Disconnect(retiringConn);
            retiringConn = default;
        }

        SendMovementInput();
        transform.position = new Vector3(currentPosition.x, 0f, currentPosition.y);
    }

    private static void DrainSharedDriverEvents()
    {
        DataStreamReader stream;
        NetworkConnection conn;
        NetworkEvent.Type cmd;

        while ((cmd = driver.PopEvent(out conn, out stream)) != NetworkEvent.Type.Empty)
        {
            if (!connToClient.TryGetValue(conn, out CentralizedClient owner) || owner == null)
                continue;

            if (cmd == NetworkEvent.Type.Data)
            {
                PacketType type = (PacketType)stream.ReadByte();
                owner.HandlePacket(conn, type, ref stream);
            }
            else if (cmd == NetworkEvent.Type.Disconnect)
            {
                connToClient.Remove(conn);
                if (owner.serverConn == conn) owner.serverConn = default;
                if (owner.pendingConn == conn) owner.pendingConn = default;
                if (owner.retiringConn == conn) owner.retiringConn = default;
            }
        }
    }

    private void HandlePacket(NetworkConnection conn, PacketType type, ref DataStreamReader stream)
    {
        if (handoffInProgress || conn != serverConn)
            return;

        if (type == PacketType.WorldSnapshot)
        {
            int count = stream.ReadInt();
            for (int i = 0; i < count; i++)
            {
                PlayerState state = MeshProtocol.ReadPlayerState(ref stream);
                if (state.PlayerId == myPlayerId)
                {
                    currentPosition = state.Position;
                    if (state.EchoClientTimestamp > 0)
                    {
                        double rttMs = (Time.realtimeSinceStartupAsDouble - state.EchoClientTimestamp) * 1000.0;
                        rttWindowSamples.Add(rttMs);
                    }
                }
            }
        }
        else if (type == PacketType.AuthorityHandoff)
        {
            int newRegion = stream.ReadInt();
            int targetPlayerId = stream.ReadInt();
            if (targetPlayerId == myPlayerId && !handoffInProgress)
            {
                handoffInProgress = true;
                handoffStartTime = Time.time;
                activeRegionIndex = newRegion;
                ushort newPort = (newRegion == 0) ? region0Port : region1Port;
                if(activeRegionIndex == 0)
                {
                    if (!isHeadlessBot)
                    {
                        if (renderer != null)
                            renderer.material.color = Color.blue;
                    }
                }
                else
                {
                    if (!isHeadlessBot)
                    {
                        if (renderer != null)
                            renderer.material.color = Color.red;
                    }
                }
                pendingConn = driver.Connect(NetworkEndpoint.Parse(serverIp, newPort));
                if (pendingConn.IsCreated)
                    connToClient[pendingConn] = this;
            }
        }
    }

    private void SendMovementInput()
    {
        if (!serverConn.IsCreated || handoffInProgress)
            return;

        if (driver.GetConnectionState(serverConn) != NetworkConnection.State.Connected)
            return;

        if (!connectedToActiveServer)
        {
            if (driver.BeginSend(NetworkPipeline.Null, serverConn, out DataStreamWriter w) >= 0)
            {
                w.WriteByte((byte)PacketType.ClientRegistration);
                w.WriteInt(myPlayerId);
                w.WriteFloat(currentPosition.x);
                w.WriteFloat(currentPosition.y);
                driver.EndSend(w);
                connectedToActiveServer = true;
            }
            return;
        }

        Vector2 move;
        if (isHeadlessBot)
        {
            if (Time.time >= nextDirectionChangeTime)
                PickNewBotDirection();

            if (currentPosition.x > maxX) botMoveDir.x = -Mathf.Abs(botMoveDir.x);
            if (currentPosition.x < -maxX) botMoveDir.x = Mathf.Abs(botMoveDir.x);
            if (currentPosition.y > maxZ) botMoveDir.y = -Mathf.Abs(botMoveDir.y);
            if (currentPosition.y < -maxZ) botMoveDir.y = Mathf.Abs(botMoveDir.y);

            move = botMoveDir;
        }
        else
        {
          move = new Vector2(Input.GetAxisRaw("Horizontal"), Input.GetAxisRaw("Vertical"));
        }
        if (move != Vector2.zero)
        {
                inputSeq++;
                if (driver.BeginSend(NetworkPipeline.Null, serverConn, out DataStreamWriter w) >= 0)
                {
                    w.WriteByte((byte)PacketType.ClientInput);
                    w.WriteInt(myPlayerId);
                    w.WriteUInt(inputSeq);
                    w.WriteFloat(move.x);
                    w.WriteFloat(move.y);
                    w.WriteDouble(Time.realtimeSinceStartupAsDouble);
                    driver.EndSend(w);
                }
        }
    }
    private void PickNewBotDirection()
    {
        float angle = Random.Range(0f, Mathf.PI * 2f);
        botMoveDir = new Vector2(Mathf.Cos(angle), Mathf.Sin(angle)).normalized;
        nextDirectionChangeTime = Time.time + Random.Range(1.5f, 4.0f);
    }
    private static void FlushClientMetricsWindow()
    {
    // if (rttWindowSamples.Count == 0 && handoffWindowSamples.Count == 0)
     //   return;

        double p50Rtt = 0, p95Rtt = 0, p99Rtt = 0;
        int rttCount = rttWindowSamples.Count;
        if (rttCount > 0)
        {
            rttWindowSamples.Sort();
            p50Rtt = rttWindowSamples[rttCount / 2];
            p95Rtt = rttWindowSamples[Mathf.Clamp((int)(rttCount * 0.95f), 0, rttCount - 1)];
            p99Rtt = rttWindowSamples[Mathf.Clamp((int)(rttCount * 0.99f), 0, rttCount - 1)];
        }

        double p50Handoff = 0, p99Handoff = 0;
        int handoffCount = handoffWindowSamples.Count;
        if (handoffCount > 0)
        {
            handoffWindowSamples.Sort();
            p50Handoff = handoffWindowSamples[handoffCount / 2];
            p99Handoff = handoffWindowSamples[Mathf.Clamp((int)(handoffCount * 0.99f), 0, handoffCount - 1)];
        }

            string row = $"{Time.time:F2},{activeInstanceCount},{rttCount}," +
                     $"{p50Rtt:F2},{p95Rtt:F2},{p99Rtt:F2}," +
                     $"{handoffCount},{p50Handoff:F2},{p99Handoff:F2}\n";
            File.AppendAllText(sharedLogPath, row);

            rttWindowSamples.Clear();
            handoffWindowSamples.Clear();


    }

    void OnDisable()
    {
        if (driver.IsCreated)
        {
            if (serverConn.IsCreated)
            {
                connToClient.Remove(serverConn);
                driver.Disconnect(serverConn);
                serverConn = default;
            }
            if (pendingConn.IsCreated)
            {
                connToClient.Remove(pendingConn);
                driver.Disconnect(pendingConn);
                pendingConn = default;
            }
            if (retiringConn.IsCreated)
            {
                connToClient.Remove(retiringConn);
                driver.Disconnect(retiringConn);
                retiringConn = default;
            }
        }

       // if (!string.IsNullOrEmpty(logPath) && csvLog.Length > 0)
           // File.WriteAllText(logPath, csvLog.ToString());

        activeInstanceCount--;
        if (activeInstanceCount <= 0 && driver.IsCreated)
        {
             FlushClientMetricsWindow();
          //  if (!string.IsNullOrEmpty(sharedLogPath) && sharedCsvLog.Length > 0)
          //  {
           //     File.WriteAllText(sharedLogPath, sharedCsvLog.ToString());
           //     Debug.Log($"[CentralizedClient] Saved aggregated client CSV to {sharedLogPath}");
           // }
            telemetryInitialized = false;

            if (driver.IsCreated)
            {
                driver.Dispose();
                connToClient.Clear();
            }
            activeInstanceCount = 0;
        }
    }

}