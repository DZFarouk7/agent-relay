using System.Net;
using System.Net.Sockets;

// Headless relay for the VPS. Listens for agents on :2405 and clients on :2404,
// and pipes each client's bytes to its agent over one multiplexed connection.
// Frame: [4-byte len][kind][4-byte id][payload]  kind 0=new 1=data 2=close.
const int DefAgentPort = 2405;
const int DefClientPort = 2404;
int AgentPort = args.Length > 0 ? int.Parse(args[0]) : DefAgentPort;
int ClientPort = args.Length > 1 ? int.Parse(args[1]) : DefClientPort;

var clients = new TcpListener(IPAddress.Any, ClientPort);
var agents = new TcpListener(IPAddress.Any, AgentPort);
clients.Start(); agents.Start();
Console.WriteLine($"[gw] clients :{ClientPort} agents :{AgentPort}");

var streams = new Dictionary<long, NetworkStream>();
NetworkStream? agent = null;

static async Task WriteFrameAsync(NetworkStream s, byte kind, int id, byte[]? payload, CancellationToken ct)
{
    var buf = new byte[9 + (payload?.Length ?? 0)];
    buf[0] = kind;
    buf[1] = (byte)(id >> 24); buf[2] = (byte)(id >> 16); buf[3] = (byte)(id >> 8); buf[4] = (byte)id;
    payload?.CopyTo(buf, 5);
    await s.WriteAsync(BitConverter.GetBytes(buf.Length), ct);
    await s.WriteAsync(buf, ct);
}

// agent side
_ = Task.Run(async () => {
    while (true) {
        var ac = await agents.AcceptTcpClientAsync();
        var as_ = ac.GetStream();
        agent = as_;
        Console.WriteLine("[gw] agent connected");
        try {
            while (true) {
                var lenBuf = new byte[4]; await as_.ReadExactlyAsync(lenBuf);
                var len = BitConverter.ToInt32(lenBuf);
                var head = new byte[5]; await as_.ReadExactlyAsync(head);
                var kind = head[0];
                var id = (head[1] << 24) | (head[2] << 16) | (head[3] << 8) | head[4];
                var payload = new byte[len - 5];
                if (payload.Length > 0) await as_.ReadExactlyAsync(payload);
                NetworkStream? cs; lock (streams) streams.TryGetValue(id, out cs);
                if (cs == null) continue;
                if (kind == 1) await cs.WriteAsync(payload);
                else if (kind == 2) { lock (streams) streams.Remove(id); cs.Close(); }
            }
        } catch { Console.WriteLine("[gw] agent dropped"); lock (streams) streams.Clear(); agent = null; }
    }
});

// client side
int next = 0;
_ = Task.Run(async () => {
    while (true) {
        var cc = await clients.AcceptTcpClientAsync();
        int id = Interlocked.Increment(ref next);
        var cs = cc.GetStream();
        lock (streams) streams[id] = cs;
        Console.WriteLine($"[gw] client {id} from {cc.Client.RemoteEndPoint}");
        var a = agent;
        if (a != null) _ = WriteFrameAsync(a, 0, id, Array.Empty<byte>(), CancellationToken.None);
        _ = Task.Run(async () => {
            var buf = new byte[65536];
            try {
                while (true) {
                    var n = await cs.ReadAsync(buf);
                    if (n <= 0) break;
                    var p = new byte[n]; buf.AsSpan(0, n).CopyTo(p);
                    if (a != null) await WriteFrameAsync(a, 1, id, p, CancellationToken.None);
                }
            } catch { }
            lock (streams) streams.Remove(id);
            try { if (a != null) await WriteFrameAsync(a, 2, id, Array.Empty<byte>(), CancellationToken.None); } catch { }
            cc.Close();
        });
    }
});

await Task.Delay(-1);