package com.signal.network.pro.core;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ApplicationInfo;
import android.content.pm.PackageManager;
import android.net.ConnectivityManager;
import android.net.LinkProperties;
import android.net.Network;
import android.net.VpnService;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import android.os.ParcelFileDescriptor;
import android.util.Log;

import com.signal.network.pro.SignalConfig;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class SignalVpnService extends VpnService implements Runnable {

    private static final String TAG = "SignalVpn";

    // ── Intent actions ─────────────────────────────────────────────────────
    public static final String ACTION_STOP        = "com.signal.network.pro.STOP";
    public static final String ACTION_SET_APP     = "com.signal.network.pro.SET_APP";
    public static final String ACTION_FREEZE      = "com.signal.network.pro.FREEZE";
    public static final String ACTION_GHOST       = "com.signal.network.pro.GHOST";
    public static final String ACTION_AUTO_FREEZE = "com.signal.network.pro.AUTO_FREEZE";
    public static final String ACTION_TELEPORT    = "com.signal.network.pro.TELEPORT";

    // ── Feature flags ──────────────────────────────────────────────────────
    public static volatile boolean isFreeze     = false;
    public static volatile boolean isGhost      = false;
    public static volatile boolean isAutoFreeze = false;

    // ── Teleport ───────────────────────────────────────────────────────────
    public static volatile boolean isTeleport      = false;
    public static volatile long    teleportBlockUntil = 0L;
    /** One recorded movement packet and the moment it was recorded. */
    static final class TelPkt {
        final byte[] data; final long t;
        /** The flow this packet was recorded on: it is replayed to exactly that flow. */
        final int srcIp, srcPrt, dstIp, dstPrt;
        TelPkt(byte[] data, long t, int srcIp, int srcPrt, int dstIp, int dstPrt) {
            this.data = data; this.t = t;
            this.srcIp = srcIp; this.srcPrt = srcPrt; this.dstIp = dstIp; this.dstPrt = dstPrt;
        }
    }
    public static final java.util.concurrent.ConcurrentLinkedQueue<TelPkt> teleportQueue =
        new java.util.concurrent.ConcurrentLinkedQueue<TelPkt>();

    public static volatile int telDstIp  = 0;
    public static volatile int telDstPrt = 0;
    public static volatile int telSrcIp  = 0;
    public static volatile int telSrcPrt = 0;

    // ── TCP flags ──────────────────────────────────────────────────────────
    private static final int FIN = 0x01;
    private static final int SYN = 0x02;
    private static final int RST = 0x04;
    private static final int PSH = 0x08;
    private static final int ACK = 0x10;

    // ── Auto-Freeze ────────────────────────────────────────────────────────
    private volatile long lastFireTimestamp = 0;
    private final Handler  mainHandler    = new Handler(Looper.getMainLooper());
    private final Runnable stopFreezeTask = new Runnable() {
        @Override public void run() {
            if (System.currentTimeMillis() - lastFireTimestamp >= SignalConfig.AUTO_FREEZE_TIMEOUT_MS
                    && isAutoFreeze) {
                isFreeze = false;
            }
        }
    };

    // ── Engine ─────────────────────────────────────────────────────────────
    private volatile boolean     running   = false;
    private volatile String      targetPkg = "";
    private ParcelFileDescriptor tunFd;
    private volatile Thread      vpnThread;
    private ExecutorService      threadPool;

    /** The live service object, so every "stop" in the app can close the tunnel directly (see requestStop). */
    private static volatile SignalVpnService instance;
    /** True once shutdown() ran on this object; the object may still linger until the system unbinds it. */
    private volatile boolean stopped = false;

    /**
     * Really stops the VPN: closes the tunnel and removes the VPN key icon.
     * stopService() alone is NOT enough for a VpnService: the system keeps the service bound while the
     * tunnel exists, so onDestroy() (and therefore shutdown()) never ran and the tunnel stayed up forever.
     * Safe to call from any thread, and when the service is not running (then it does nothing).
     */
    public static void requestStop() {
        final SignalVpnService s = instance;
        if (s == null) return;
        s.runControl(new Runnable() { @Override public void run() { s.shutdown(); } });
    }

    private final ConcurrentHashMap<String, UdpSession> udpSessions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, TcpRelay>   tcpRelays   = new ConcurrentHashMap<>();

    // ══════════════════════════════════════════════════════════════════════
    //  FREEZE — Design V33
    // ══════════════════════════════════════════════════════════════════════
    //
    //  The core problem: when freeze is ON the server keeps receiving the
    //  enemy's real movement.  The enemy is at position P_real on the server
    //  but the client still shows P_frozen (the last position before freeze).
    //  When the user fires at P_frozen the server does the hit-test at
    //  P_real → miss.  This is what causes "no damage registered".
    //
    //  ── Solution: Continuous hitbox-refresh injection ──────────────────
    //
    //  While freeze is ON we still BUFFER every inbound enemy-position
    //  packet.  But additionally, every time the client sends a FIRE packet
    //  outbound (detected by size heuristic), we IMMEDIATELY inject the
    //  LATEST buffered position packet back into the TUN before the fire
    //  packet reaches the server.
    //
    //  Effect: from the client's perspective the enemy "snaps" to the real
    //  server position for one frame, the hit is registered, then the
    //  buffered view returns.  Because this happens at ~network speed the
    //  visual snap is imperceptible but the server always sees a consistent
    //  position → damage always registers.
    //
    //  This handles every scenario:
    //   • Enemy moved around a wall → real position follows them
    //   • Enemy circled a building  → real position updated continuously
    //   • Enemy changed floor/height → real position updated continuously
    //   • Ice wall in the way → irrelevant; server has the real position
    //
    //  ── What we NEVER touch ────────────────────────────────────────────
    //   • Outbound packets (client → server): untouched in all cases.
    //   • Inbound packets > 450 B: always forwarded (health, kills, score).
    //   • Inbound packets < 20 B: always forwarded (keep-alives).
    //
    //  ── Defreeze ───────────────────────────────────────────────────────
    //  When freeze is deactivated we drain the full buffer into the TUN in
    //  one synchronous burst so the hitbox snaps to server truth instantly
    //  with zero added latency.
    // ══════════════════════════════════════════════════════════════════════

    /** Maximum enemy-update packets held in the ring-buffer while freeze is ON. */
    private static final int FREEZE_BUF_MAX = 512;

    /**
     * Ring-buffer of the latest inbound enemy-position packets received
     * while freeze is active.  Each entry is a fully-assembled IP/UDP packet
     * ready to write into the TUN fd.
     *
     * Access pattern: udpReceiveLoop offers (writer); ACTION_FREEZE drain +
     * outbound-fire injection reads/polls (reader).  ConcurrentLinkedQueue
     * is safe for concurrent single-offer / single-poll.
     */
    private final java.util.concurrent.ConcurrentLinkedQueue<byte[]> freezeBuf =
        new java.util.concurrent.ConcurrentLinkedQueue<>();
    private volatile int freezeBufSize = 0;

    /**
     * The single most-recent enemy-position packet.  Updated atomically on
     * every inbound position packet while freeze is active.  Used to inject
     * the latest known real position just before a fire packet is forwarded,
     * so the server hit-test always matches what the client aimed at.
     */
    private volatile byte[] freezeLatestPositionPkt = null;

    // ── Steady-stream detector (which inbound sizes are player-position updates) ──
    private static final int SIZE_RING = 24;
    private final long[][] sizeSeen = new long[512][SIZE_RING];
    private final int[] sizeIdx = new int[512];
    private final Object sizeLock = new Object();
    private volatile int freezeMinRate = SignalConfig.FREEZE_MIN_RATE_DEFAULT;
    private volatile long rateReadAt = 0L;

    /** Records an inbound packet size; true when this size arrived at least freezeMinRate times in the last second. */
    private boolean observeInboundSize(int n) {
        if (n < 0 || n >= 512) return false;
        long now = System.currentTimeMillis();
        if (now - rateReadAt > 1000L) { rateReadAt = now; freezeMinRate = SignalConfig.getFreezeMinRate(this); }
        int need = Math.max(1, Math.min(SIZE_RING, freezeMinRate));
        if (need <= 1) return true;   // default: every 20-450 B packet counts as a player update (full freeze)
        synchronized (sizeLock) {
            long[] r = sizeSeen[n];
            int i = sizeIdx[n];
            r[i] = now;
            sizeIdx[n] = (i + 1) % SIZE_RING;
            int c = 0;
            for (int k = 0; k < SIZE_RING; k++) if (r[k] != 0 && now - r[k] <= 1000L) c++;
            return c >= need;
        }
    }

    /**
     * Drain all buffered packets into TUN immediately (called on defreeze).
     */
    private void drainFreezeBuf(FileOutputStream tunOut) {
        if (tunOut == null) return;
        byte[] pkt;
        while ((pkt = freezeBuf.poll()) != null) {
            freezeBufSize--;
            synchronized (tunOut) {
                try { tunOut.write(pkt, 0, pkt.length); }
                catch (Exception ignored) {}
            }
        }
        freezeBufSize = 0;
        freezeLatestPositionPkt = null;
    }

    /**
     * Inject the latest real enemy position into the TUN right before
     * forwarding a fire packet.  This ensures the server hit-test uses the
     * correct position regardless of where the enemy moved during freeze.
     *
     * Called from handleUdp() on the tunnel-read thread, so tunOut is the
     * live tunnel output stream.
     */
    private void injectLatestPositionIfFreezing(FileOutputStream tunOut) {
        byte[] latest = freezeLatestPositionPkt;
        if (latest == null || tunOut == null) return;
        synchronized (tunOut) {
            try { tunOut.write(latest, 0, latest.length); }
            catch (Exception ignored) {}
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Inner classes
    // ──────────────────────────────────────────────────────────────────────
    private static final class UdpSession {
        final DatagramSocket socket;
        volatile long lastTouch;
        UdpSession(DatagramSocket s) { socket = s; lastTouch = System.currentTimeMillis(); }
    }

    private final class TcpRelay {
        final int srcIp, srcPort, dstIp, dstPort;
        Socket       serverSocket;
        java.io.InputStream  serverIn;
        java.io.OutputStream serverOut;
        volatile int     seq, ack;
        volatile boolean live = true, ready = false;
        volatile long    lastTouch;

        TcpRelay(int sIp, int sPt, int dIp, int dPt, int clientIsn) {
            srcIp = sIp; srcPort = sPt; dstIp = dIp; dstPort = dPt;
            ack = clientIsn + 1;
            seq = (int)(System.nanoTime() & 0x3FFFFFFF) + 1;
            lastTouch = System.currentTimeMillis();
        }
        void kill() {
            live = false;
            try { if (serverSocket != null) serverSocket.close(); } catch (Exception ignored) {}
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Lifecycle
    // ──────────────────────────────────────────────────────────────────────
    @Override public void onCreate() {
        super.onCreate();
        threadPool = Executors.newCachedThreadPool();
        instance = this;
        startForegroundNotification();
    }

    /**
     * After an explicit stop this object can still receive a start command (it lives until the system
     * unbinds it, which happens a moment after the tunnel is gone). Give it a fresh working state then.
     */
    private synchronized void reviveIfStopped() {
        if (!stopped) return;
        stopped = false;
        if (threadPool == null) threadPool = Executors.newCachedThreadPool();
        control = Executors.newSingleThreadExecutor();
        instance = this;
        startForegroundNotification();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (intent == null || intent.getAction() == null) return START_NOT_STICKY;
        String action = intent.getAction();
        if (!ACTION_STOP.equals(action)) reviveIfStopped();

        if (ACTION_SET_APP.equals(action)) {
            String pkg = intent.getStringExtra("PACKAGE");
            final String chosen = pkg != null ? pkg : "";
            // Tearing a tunnel down / building a new one can take a while: never on the UI thread,
            // otherwise every counter on screen freezes for that time when Start / Stop is pressed.
            runControl(new Runnable() { @Override public void run() { targetPkg = chosen; restartVpn(); } });

        } else if (ACTION_STOP.equals(action)) {
            runControl(new Runnable() { @Override public void run() { shutdown(); } });
            return START_NOT_STICKY;

        } else if (ACTION_FREEZE.equals(action)) {
            boolean on = !isFreeze;
            isFreeze = on;
            if (!on) {
                // Defreeze: snap hitbox to server truth instantly
                drainFreezeBuf(curTunOut);
            }
            ensureRunning();

        } else if (ACTION_GHOST.equals(action)) {
            isGhost = !isGhost;
            ensureRunning();

        } else if (ACTION_AUTO_FREEZE.equals(action)) {
            isAutoFreeze = !isAutoFreeze;
            if (!isAutoFreeze) {
                isFreeze = false;
                mainHandler.removeCallbacks(stopFreezeTask);
                freezeBuf.clear(); freezeBufSize = 0;
                freezeLatestPositionPkt = null;
            }
            ensureRunning();

        } else if (ACTION_TELEPORT.equals(action)) {
            if (!isTeleport) {
                synchronized (teleportLock) {
                    if (!teleportReplaying) teleportQueue.clear();
                    isTeleport = true;
                }
            } else {
                // Atomic release: from the moment recording stops, live movement is queued behind the
                // replay (never sent ahead of it), otherwise the server could see a NEWER position
                // first and then drop the older replayed hops -> player left half way.
                synchronized (teleportLock) {
                    isTeleport = false;
                    flushTeleportPackets();
                }
            }
            ensureRunning();

        }
        return START_NOT_STICKY;
    }

    /** Start / stop work runs in order on its own thread (falls back to the caller if that thread is gone). */
    private volatile java.util.concurrent.ExecutorService control = Executors.newSingleThreadExecutor();

    private void runControl(Runnable r) {
        try { control.execute(r); }
        catch (Throwable rejected) { try { r.run(); } catch (Throwable ignored) {} }
    }

    @Override public void onTaskRemoved(Intent rootIntent) { shutdown(); super.onTaskRemoved(rootIntent); }
    @Override public void onRevoke()  { shutdown(); super.onRevoke(); }
    @Override public void onDestroy() {
        shutdown();
        if (instance == this) instance = null;
        super.onDestroy();
    }
    @Override public android.os.IBinder onBind(Intent intent) { return null; }

    // ──────────────────────────────────────────────────────────────────────
    //  Engine control
    // ──────────────────────────────────────────────────────────────────────
    private synchronized void ensureRunning() {
        if (stopped) return;
        if (!running || vpnThread == null || !vpnThread.isAlive()) {
            running = true;
            vpnThread = new Thread(this, "SignalVpn-main");
            vpnThread.start();
        }
    }

    private synchronized void restartVpn() {
        if (stopped) return;
        haltEngine(false);
        running = true;
        vpnThread = new Thread(this, "SignalVpn-main");
        vpnThread.start();
    }

    private void haltEngine(boolean resetFlags) {
        running = false;
        if (vpnThread != null) { vpnThread.interrupt(); vpnThread = null; }
        teardownTunnel();
        if (resetFlags) {
            isFreeze = isGhost = isAutoFreeze = false;
            mainHandler.removeCallbacks(stopFreezeTask);
            freezeBuf.clear(); freezeBufSize = 0;
            freezeLatestPositionPkt = null;
        }
    }

    private synchronized void shutdown() {
        stopped = true;
        haltEngine(true);
        if (threadPool != null) { threadPool.shutdownNow(); threadPool = null; }
        synchronized (teleportLock) {
            isTeleport = teleportReplaying = false;
            teleportBlockUntil = 0L;
            teleportQueue.clear();
        }
        freezeBuf.clear(); freezeBufSize = 0;
        freezeLatestPositionPkt = null;
        stopForeground(true);
        try { control.shutdown(); } catch (Throwable ignored) {}
        stopSelf();
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Main tunnel thread
    // ──────────────────────────────────────────────────────────────────────
    @Override public void run() {
        try { runTunnel(); }
        catch (Exception e) { Log.e(TAG, "run: " + e.getMessage()); }
        finally {
            // Only the CURRENT engine thread may tear the engine down. An older thread that is just
            // finishing after a restart / stop must not close the tunnel of the engine that replaced it.
            if (vpnThread == Thread.currentThread()) { teardownTunnel(); running = false; }
        }
    }

    private void runTunnel() throws Exception {
        Builder b = new Builder();
        b.setSession("Signal Network");
        b.addAddress(SignalConfig.TUN_ADDRESS, SignalConfig.TUN_PREFIX);
        b.addRoute("0.0.0.0", 0);
        b.setMtu(SignalConfig.TUN_MTU);
        b.setBlocking(true);

        for (String dns : resolveSystemDns()) {
            try { b.addDnsServer(dns); } catch (Exception ignored) {}
        }
        try { b.addDisallowedApplication(getPackageName()); } catch (Exception ignored) {}

        List<ApplicationInfo> allApps;
        try { allApps = getPackageManager().getInstalledApplications(PackageManager.GET_META_DATA); }
        catch (Exception e) { allApps = new ArrayList<>(); }

        if (!targetPkg.isEmpty()) {
            for (ApplicationInfo app : allApps)
                if (!app.packageName.equals(targetPkg) && !app.packageName.equals(getPackageName()))
                    try { b.addDisallowedApplication(app.packageName); } catch (Exception ignored) {}
        } else {
            for (ApplicationInfo app : allApps)
                if (!app.packageName.equals(getPackageName()))
                    try { b.addDisallowedApplication(app.packageName); } catch (Exception ignored) {}
        }

        final ParcelFileDescriptor myFd = b.establish();
        if (myFd == null) { running = false; return; }
        tunFd = myFd;

        final FileInputStream  tunIn  = new FileInputStream(myFd.getFileDescriptor());
        final FileOutputStream tunOut = new FileOutputStream(myFd.getFileDescriptor());
        curTunOut = tunOut;

        try {
            Log.i(TAG, "Tunnel UP — target=" + targetPkg);
            startSessionCleanup(tunOut);

            // A read() blocked on the tunnel keeps the tunnel (and the VPN key icon) alive even after
            // its descriptor was closed from another thread. So wait for data with a short poll()
            // timeout and re-check the stop conditions: the loop always ends within ~250 ms of a stop.
            final android.system.StructPollfd pfd = new android.system.StructPollfd();
            pfd.fd = myFd.getFileDescriptor();
            pfd.events = (short) android.system.OsConstants.POLLIN;
            final android.system.StructPollfd[] pfds = new android.system.StructPollfd[]{ pfd };

            byte[] buf = new byte[65536];
            while (running && myFd.getFileDescriptor().valid()) {
                try {
                    pfd.revents = 0;
                    int ready = android.system.Os.poll(pfds, 250);
                    if (ready <= 0) continue;
                    if ((pfd.revents & android.system.OsConstants.POLLIN) == 0) break;   // error / hang-up
                } catch (android.system.ErrnoException e) {
                    if (e.errno == android.system.OsConstants.EINTR) continue;
                    if (running) Log.w(TAG, "tun poll: " + e.getMessage());
                    break;
                } catch (Exception e) {
                    if (running) Log.w(TAG, "tun poll: " + e.getMessage());
                    break;
                }

                int n;
                try { n = tunIn.read(buf); }
                catch (Exception e) { if (running) Log.w(TAG, "tun read: " + e.getMessage()); break; }
                if (n < 20) continue;
                if ((buf[0] & 0xF0) != 0x40) continue;
                int ihl = (buf[0] & 0x0F) << 2;
                if (ihl < 20 || ihl > n) continue;

                int proto = buf[9] & 0xFF;
                if      (proto == 17) handleUdp(buf, n, ihl, tunOut);
                else if (proto == 6)  handleTcp(buf, n, ihl, tunOut);
            }
        } finally {
            safeClose(tunIn);
            safeClose(tunOut);
            // This engine's own tunnel must always be released when its thread ends.
            try { myFd.close(); } catch (Exception ignored) {}
            if (tunFd == myFd) tunFd = null;
        }
    }

    private void startSessionCleanup(final FileOutputStream tunOut) {
        threadPool.execute(new Runnable() {
            @Override public void run() {
                while (running) {
                    try { Thread.sleep(SignalConfig.SESSION_CLEAN_INTERVAL_MS); }
                    catch (InterruptedException e) { break; }
                    long now = System.currentTimeMillis();
                    for (Map.Entry<String, TcpRelay> e : tcpRelays.entrySet()) {
                        TcpRelay r = e.getValue();
                        if (!r.live || (now - r.lastTouch) > SignalConfig.TCP_SESSION_TIMEOUT_MS) {
                            tcpRelays.remove(e.getKey()); r.kill();
                        }
                    }
                    for (Map.Entry<String, UdpSession> e : udpSessions.entrySet()) {
                        UdpSession s = e.getValue();
                        if (s.socket.isClosed() || (now - s.lastTouch) > SignalConfig.UDP_SESSION_TIMEOUT_MS) {
                            udpSessions.remove(e.getKey()); closeSocket(s.socket);
                        }
                    }
                }
            }
        });
    }

    // ──────────────────────────────────────────────────────────────────────
    //  TCP
    // ──────────────────────────────────────────────────────────────────────
    private void handleTcp(byte[] pkt, int len, int ihl, final FileOutputStream tunOut) {
        if (len < ihl + 20) return;
        final int srcIp  = readInt(pkt, 12);
        final int dstIp  = readInt(pkt, 16);
        final int srcPrt = readUShort(pkt, ihl);
        final int dstPrt = readUShort(pkt, ihl + 2);
        final int seq    = readInt(pkt, ihl + 4);
        final int flags  = pkt[ihl + 13] & 0xFF;

        int dataOffset = ((pkt[ihl + 12] & 0xFF) >> 4) << 2;
        if (dataOffset < 20) dataOffset = 20;
        int payloadOffset = ihl + dataOffset;
        int payloadLen    = payloadOffset >= len ? 0 : len - payloadOffset;

        boolean isSyn = (flags & SYN) != 0 && (flags & ACK) == 0;
        boolean isFin = (flags & FIN) != 0;
        boolean isRst = (flags & RST) != 0;
        final String key = srcIp + ":" + srcPrt + "-" + dstIp + ":" + dstPrt;

        if (isSyn) {
            TcpRelay old = tcpRelays.remove(key);
            if (old != null) old.kill();
            final TcpRelay relay = new TcpRelay(srcIp, srcPrt, dstIp, dstPrt, seq);
            tcpRelays.put(key, relay);
            threadPool.execute(new Runnable() {
                @Override public void run() { connectTcpRelay(relay, key, tunOut); }
            });
            return;
        }

        TcpRelay relay = tcpRelays.get(key);
        if (relay == null || !relay.live) return;
        relay.lastTouch = System.currentTimeMillis();

        if (isRst) { tcpRelays.remove(key); relay.kill(); return; }
        if (isFin) {
            relay.ack = seq + 1;
            sendTcp(relay, ACK, null, 0, 0, tunOut);
            tcpRelays.remove(key); relay.kill(); return;
        }

        if (payloadLen > 0) {
            if (!relay.ready) {
                long deadline = System.currentTimeMillis() + 3000;
                while (!relay.ready && relay.live && System.currentTimeMillis() < deadline) {
                    try { Thread.sleep(5); } catch (InterruptedException ignored) {}
                }
            }
            if (relay.ready && relay.serverOut != null && relay.live) {
                try {
                    relay.serverOut.write(pkt, payloadOffset, payloadLen);
                    relay.serverOut.flush();
                    relay.ack = seq + payloadLen;
                    sendTcp(relay, ACK, null, 0, 0, tunOut);
                } catch (Exception e) {
                    Log.w(TAG, "fwd→srv: " + e.getMessage());
                    sendTcp(relay, RST | ACK, null, 0, 0, tunOut);
                    tcpRelays.remove(key); relay.kill();
                }
            }
        }
    }

    private void connectTcpRelay(final TcpRelay r, final String key, final FileOutputStream tunOut) {
        try {
            Socket s = new Socket();
            protect(s);
            s.setTcpNoDelay(true); s.setSoTimeout(30000); s.setKeepAlive(true);
            s.setPerformancePreferences(0, 1, 2);
            s.setReceiveBufferSize(65536); s.setSendBufferSize(65536);
            InetAddress dst = InetAddress.getByAddress(intToBytes(r.dstIp));
            s.connect(new InetSocketAddress(dst, r.dstPort), 10000);
            r.serverSocket = s; r.serverIn = s.getInputStream(); r.serverOut = s.getOutputStream();
            sendTcp(r, SYN | ACK, null, 0, 0, tunOut); r.seq++; r.ready = true;
            final TcpRelay fr = r; final String fk = key; final FileOutputStream fo = tunOut;
            threadPool.execute(new Runnable() {
                @Override public void run() { relayServerToTun(fr, fk, fo); }
            });
        } catch (Exception e) {
            Log.w(TAG, "connect→" + r.dstPort + ": " + e.getMessage());
            sendTcp(r, RST | ACK, null, 0, 0, tunOut);
            tcpRelays.remove(key); r.kill();
        }
    }

    private void relayServerToTun(TcpRelay r, String key, FileOutputStream tunOut) {
        byte[] buf = new byte[SignalConfig.TCP_MSS];
        try {
            while (running && r.live) {
                int n;
                try { n = r.serverIn.read(buf, 0, SignalConfig.TCP_MSS); }
                catch (Exception e) { break; }
                if (n <= 0) break;
                int off = 0;
                while (off < n && r.live) {
                    int chunk = Math.min(SignalConfig.TCP_MSS, n - off);
                    sendTcp(r, PSH | ACK, buf, off, chunk, tunOut);
                    r.seq += chunk; off += chunk;
                }
                r.lastTouch = System.currentTimeMillis();
            }
        } catch (Exception e) { Log.w(TAG, "relay←srv: " + e.getMessage()); }
        finally {
            tcpRelays.remove(key);
            if (r.live) { sendTcp(r, FIN | ACK, null, 0, 0, tunOut); r.seq++; }
            r.kill();
        }
    }

    private void sendTcp(TcpRelay r, int flags, byte[] data, int dOff, int dLen, FileOutputStream tunOut) {
        if (!r.live && (flags & RST) == 0) return;
        int optLen = 0; byte[] opts = null;
        if ((flags & SYN) != 0 && (flags & ACK) != 0) {
            int mss = SignalConfig.TCP_MSS;
            opts = new byte[]{ 2, 4, (byte)(mss >> 8), (byte)(mss & 0xFF), 1, 0, 0, 0 };
            optLen = opts.length;
        }
        int tcpHeaderLen = ((20 + optLen + 3) / 4) * 4;
        int totalLen = 20 + tcpHeaderLen + dLen;
        byte[] pkt = new byte[totalLen];

        pkt[0] = 0x45; pkt[1] = 0x10;
        writeShort(pkt, 2, totalLen); writeShort(pkt, 4, 0);
        pkt[6] = 0x40; pkt[7] = 0x00; pkt[8] = 64; pkt[9] = 6;
        writeInt(pkt, 12, r.dstIp); writeInt(pkt, 16, r.srcIp);
        writeShort(pkt, 20, r.dstPort); writeShort(pkt, 22, r.srcPort);
        writeInt(pkt, 24, r.seq); writeInt(pkt, 28, r.ack);
        pkt[32] = (byte)((tcpHeaderLen >> 2) << 4); pkt[33] = (byte)flags;
        pkt[34] = (byte)0xFF; pkt[35] = (byte)0xFF;

        if (opts != null) System.arraycopy(opts, 0, pkt, 40, opts.length);
        if (data != null && dLen > 0) System.arraycopy(data, dOff, pkt, 20 + tcpHeaderLen, dLen);

        int sum = 0;
        for (int i = 0; i < 20; i += 2) sum += ((pkt[i] & 0xFF) << 8) | (pkt[i+1] & 0xFF);
        while ((sum >> 16) != 0) sum = (sum & 0xFFFF) + (sum >> 16);
        sum = ~sum & 0xFFFF;
        pkt[10] = (byte)(sum >> 8); pkt[11] = (byte)(sum & 0xFF);

        int tcpLen = tcpHeaderLen + dLen;
        byte[] pseudo = new byte[12 + tcpLen];
        writeInt(pseudo, 0, r.dstIp); writeInt(pseudo, 4, r.srcIp);
        pseudo[9] = 6; pseudo[10] = (byte)(tcpLen >> 8); pseudo[11] = (byte)(tcpLen & 0xFF);
        System.arraycopy(pkt, 20, pseudo, 12, tcpLen);
        int tc = 0;
        for (int i = 0; i < pseudo.length - 1; i += 2) tc += ((pseudo[i] & 0xFF) << 8) | (pseudo[i+1] & 0xFF);
        if ((pseudo.length & 1) != 0) tc += (pseudo[pseudo.length-1] & 0xFF) << 8;
        while ((tc >> 16) != 0) tc = (tc & 0xFFFF) + (tc >> 16);
        tc = ~tc & 0xFFFF;
        pkt[36] = (byte)(tc >> 8); pkt[37] = (byte)(tc & 0xFF);

        synchronized (tunOut) {
            try { tunOut.write(pkt, 0, totalLen); }
            catch (Exception e) { Log.w(TAG, "sendTcp: " + e.getMessage()); }
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  UDP — Teleport  (original V30 logic — unmodified)
    // ──────────────────────────────────────────────────────────────────────
    //
    //  isTeleport = true  → recording mode: capture movement packets silently
    //  isTeleport = false → playback mode: flush recorded packets to server
    //
    //  While replay runs, live movement packets are NOT sent directly;
    //  they are appended to the same queue so the stream stays strictly
    //  ordered and a live packet can never overtake an older replayed one.
    //  The replay ends only when the queue is empty, then switches back to
    //  normal live forwarding.
    // ──────────────────────────────────────────────────────────────────────

    /** Delay between replayed packets (ms). Recording is ~20 pkt/s (50 ms), so 25 = 2x walking speed. */
    private static final int REPLAY_MS = 25;

    private static volatile boolean teleportReplaying = false;
    private static final Object     teleportLock      = new Object();
    private volatile FileOutputStream curTunOut = null;

    /** Recording safety limit (~30 s); beyond it every second packet is dropped (time stamps stay valid). */
    private static final int TELEPORT_RECORD_MAX = 600;

    /** Must be called with teleportLock held. */
    private static void recordTeleport(byte[] payload, int srcIp, int srcPrt, int dstIp, int dstPrt) {
        if (teleportQueue.size() >= TELEPORT_RECORD_MAX) {
            // Fix: instead of keeping alternating packets (which broke path continuity),
            // drop the OLDEST quarter of the queue. This preserves the recent path
            // (which contains the actual destination) and keeps movement smooth.
            int toDrop = TELEPORT_RECORD_MAX / 4;
            for (int i = 0; i < toDrop; i++) { teleportQueue.poll(); }
        }
        teleportQueue.offer(new TelPkt(payload, System.currentTimeMillis(), srcIp, srcPrt, dstIp, dstPrt));
    }

    /**
     * Picks the "chunk" positions: ALWAYS starts with the first recorded packet,
     * then the next hop is the first packet at least TELEPORT_CHUNK_MS later.
     * The very last position is ALWAYS added as the final hop to guarantee
     * the player lands exactly at the destination.
     *
     * Fix: the original code skipped the first packet entirely (tLast was set
     * to all.get(0).t but the first packet was never added before the loop began).
     * On short moves (jump, stairs, etc.) this caused the player to stop halfway.
     */
    private static java.util.List<TelPkt> chunkHops(java.util.List<TelPkt> all, long chunkMs) {
        java.util.List<TelPkt> out = new ArrayList<TelPkt>();
        if (all.isEmpty()) return out;
        // Default tuning (50 ms = the recording rate): EVERY recorded packet is replayed. The time
        // filter below compares jittery time stamps against 50 ms and would silently skip packets.
        if (chunkMs <= 50L) { out.addAll(all); return out; }
        // Always include the starting position
        out.add(all.get(0));
        long tLast = all.get(0).t;
        for (int i = 1; i < all.size() - 1; i++) {
            TelPkt p = all.get(i);
            if (p.t - tLast >= chunkMs) {
                out.add(p);
                tLast = p.t;
            }
        }
        // Always include the final destination packet
        if (all.size() > 1) {
            TelPkt last = all.get(all.size() - 1);
            if (out.get(out.size() - 1) != last) out.add(last);
        }
        return out;
    }

    private static java.util.List<TelPkt> drainTeleportQueue() {
        java.util.List<TelPkt> all = new ArrayList<TelPkt>();
        TelPkt p;
        while ((p = teleportQueue.poll()) != null) all.add(p);
        return all;
    }

    /** Live session of the flow a hop was recorded on (re-created when it was closed in the meantime). */
    private UdpSession telSession(TelPkt hop) throws Exception {
        final String key = hop.srcIp + "_" + hop.srcPrt + "_" + hop.dstIp + "_" + hop.dstPrt;
        synchronized (udpSessions) {
            UdpSession cur = udpSessions.get(key);
            if (cur != null && !cur.socket.isClosed()) return cur;
            DatagramSocket sock = new DatagramSocket();
            protect(sock);
            sock.setSoTimeout(60000);
            sock.setReceiveBufferSize(131072);
            sock.setSendBufferSize(131072);
            final UdpSession fresh = new UdpSession(sock);
            UdpSession prev = udpSessions.put(key, fresh);
            if (prev != null) closeSocket(prev.socket);
            final FileOutputStream fo = curTunOut;
            final int fSrcIp = hop.srcIp, fSrcPrt = hop.srcPrt, fDstPrt = hop.dstPrt;
            if (fo != null && threadPool != null) {
                threadPool.execute(new Runnable() {
                    @Override public void run() { udpReceiveLoop(fresh, fSrcIp, fSrcPrt, fDstPrt, fo); }
                });
            }
            return fresh;
        }
    }

    /** Sends one recorded hop. A failed send (socket closed under us, network blip) is retried once and never stops the replay. */
    private void sendTelHop(TelPkt hop) {
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                UdpSession s = telSession(hop);
                s.lastTouch = System.currentTimeMillis();
                s.socket.send(new DatagramPacket(hop.data, hop.data.length,
                        InetAddress.getByAddress(intToBytes(hop.dstIp)), hop.dstPrt));
                return;
            } catch (Exception e) {
                Log.w(TAG, "teleport hop send: " + e.getMessage());
            }
        }
    }

    private void flushTeleportPackets() {
        final long chunkMs = SignalConfig.getTeleportChunkMs(this);
        final long gapMs   = SignalConfig.getTeleportGapMs(this);

        final java.util.List<TelPkt> firstPlan;
        synchronized (teleportLock) {
            if (teleportQueue.isEmpty() || threadPool == null) {
                teleportQueue.clear();
                teleportReplaying = false;
                return;
            }
            // Default: every recorded packet in order. With a bigger "hop size" in Settings the server
            // receives one hop per that much recorded time instead (see chunkHops).
            firstPlan = chunkHops(drainTeleportQueue(), chunkMs);
            // From now on handleUdp keeps queueing live movement packets.
            teleportReplaying = true;
        }

        try {
        threadPool.execute(new Runnable() {
            @Override public void run() {
                try {
                    java.util.List<TelPkt> plan = firstPlan;
                    while (running) {
                        // The whole plan is always sent in order.
                        final long effGap = Math.max(10L, Math.min(gapMs, 400L / Math.max(1, plan.size())));
                        for (int h = 0; h < plan.size(); h++) {
                            TelPkt hop = plan.get(h);
                            if (!running) return;
                            boolean isFinalHop = (h == plan.size() - 1);

                            // Every hop goes to the flow it was recorded on.
                            sendTelHop(hop);

                            if (isFinalHop) {
                                // Final hop is sent 3 more times, spaced out, so the server registers
                                // the exact destination position.
                                try { Thread.sleep(30L); } catch (InterruptedException ie) { return; }
                                sendTelHop(hop);
                                try { Thread.sleep(30L); } catch (InterruptedException ie) { return; }
                                sendTelHop(hop);
                                try { Thread.sleep(50L); } catch (InterruptedException ie) { return; }
                                sendTelHop(hop);
                            } else {
                                try { Thread.sleep(effGap); }
                                catch (InterruptedException ie) { return; }
                            }
                        }
                        synchronized (teleportLock) {
                            if (isTeleport) break; // user re-enabled teleport: keep recording
                            // Live movement that arrived during the hops: continue in order.
                            java.util.List<TelPkt> more = drainTeleportQueue();
                            if (more.isEmpty()) {
                                // Caught up with live traffic -> resume normal forwarding.
                                teleportReplaying = false;
                                break;
                            }
                            plan = chunkHops(more, chunkMs);
                        }
                    }
                } catch (Exception e) {
                    Log.w(TAG, "teleport replay: " + e.getMessage());
                } finally {
                    synchronized (teleportLock) {
                        // Only leave the replay state if nothing is pending
                        // (or the engine stopped) — never strand queued packets.
                        if (isTeleport) {
                            teleportReplaying = false;      // queue kept, recording continues
                        } else if (!running || teleportQueue.isEmpty()) {
                            teleportQueue.clear();
                            teleportReplaying = false;
                        }
                    }
                }
            }
        });
        } catch (Exception rejected) {
            synchronized (teleportLock) { teleportReplaying = false; }
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  UDP — outbound handler (client → server)
    // ──────────────────────────────────────────────────────────────────────
    private void handleUdp(byte[] pkt, int len, int ihl, final FileOutputStream tunOut) {
        if (len < ihl + 8) return;
        int ipTotalLen = ((pkt[2] & 0xFF) << 8) | (pkt[3] & 0xFF);
        int dataLen    = ipTotalLen - ihl - 8;
        if (dataLen <= 0 || dataLen > 60000) return;

        final int srcIp  = readInt(pkt, 12);
        final int dstIp  = readInt(pkt, 16);
        final int srcPrt = readUShort(pkt, ihl);
        final int dstPrt = readUShort(pkt, ihl + 2);

        byte[] payload = new byte[dataLen];
        System.arraycopy(pkt, ihl + 8, payload, 0, dataLen);

        // DNS AAAA → immediate empty reply
        if (dstPrt == 53 && dataLen >= 12 && isAaaaQuery(payload, dataLen)) {
            injectUdp(emptyAaaaReply(payload, dataLen), dataLen, dstIp, 53, srcIp, srcPrt, tunOut);
            return;
        }

        // Auto-Freeze: detect fire packets
        if (isAutoFreeze) {
            boolean isGamePort = (dstPrt >= 7000 && dstPrt <= 8100)
                    || dstPrt == 10012 || dstPrt == 10011
                    || (dstPrt >= 17500 && dstPrt <= 17510)
                    || (dstPrt >= 20000 && dstPrt <= 30000);
            if (isGamePort && dataLen >= SignalConfig.FIRE_PKT_MIN && dataLen <= SignalConfig.FIRE_PKT_MAX) {
                lastFireTimestamp = System.currentTimeMillis();
                if (!isFreeze) isFreeze = true;
                mainHandler.removeCallbacks(stopFreezeTask);
                mainHandler.postDelayed(stopFreezeTask, SignalConfig.AUTO_FREEZE_TIMEOUT_MS);
            }
        }

        // Ghost: suppress outbound movement only
        // Fix: widened range from 55-160 to 40-200 to capture vertical movement packets
        // (jumps, stairs, slopes, window-exits) which can be slightly smaller or larger
        // than standard horizontal movement packets.
        boolean isMovement = (dataLen >= 40 && dataLen <= 200);
        if (isGhost && isMovement) return;

        // Teleport: record movement locally
        // Uses a narrower range (55-160) than Ghost so that fire/action packets
        // (which overlap at 40-54 bytes) continue to pass through to the server
        // during recording and replay — fixing the issue where shooting, character
        // actions and items were silently dropped while teleport was active.
        boolean isTeleportMovement = (dataLen >= 55 && dataLen <= 160);
        if (isTeleportMovement && dstPrt != 53) {
            synchronized (teleportLock) {
                if (isTeleport || teleportReplaying) {
                    telDstIp = dstIp; telDstPrt = dstPrt;
                    telSrcIp = srcIp; telSrcPrt = srcPrt;
                    recordTeleport(payload, srcIp, srcPrt, dstIp, dstPrt);
                    return;
                }
            }
        }

        // FREEZE never touches outbound traffic: nothing is injected, delayed or changed here.

        // Forward outbound packet to server (unchanged in all cases)
        final String sessionKey = srcIp + "_" + srcPrt + "_" + dstIp + "_" + dstPrt;
        UdpSession session = udpSessions.get(sessionKey);
        if (session == null || session.socket.isClosed()) {
            try {
                DatagramSocket sock = new DatagramSocket();
                protect(sock); sock.setSoTimeout(60000);
                sock.setReceiveBufferSize(131072); sock.setSendBufferSize(131072);
                UdpSession prev = udpSessions.put(sessionKey, new UdpSession(sock));
                if (prev != null) closeSocket(prev.socket);
                session = udpSessions.get(sessionKey);
                final UdpSession fs = session;
                final int fSrc = srcIp, fSPt = srcPrt, fDPt = dstPrt;
                final FileOutputStream fo = tunOut;
                threadPool.execute(new Runnable() {
                    @Override public void run() { udpReceiveLoop(fs, fSrc, fSPt, fDPt, fo); }
                });
            } catch (Exception e) { Log.w(TAG, "udp create: " + e.getMessage()); return; }
        }

        try {
            if (session != null && !session.socket.isClosed()) {
                session.lastTouch = System.currentTimeMillis();
                session.socket.send(new DatagramPacket(
                    payload, dataLen,
                    InetAddress.getByAddress(intToBytes(dstIp)), dstPrt));
            }
        } catch (Exception e) { Log.w(TAG, "udp send: " + e.getMessage()); }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  UDP receive loop — inbound: server → client
    //
    //  Freeze behaviour:
    //   • Packets 20–450 B (player position/state):
    //       - Stored as freezeLatestPositionPkt (always the newest).
    //       - Also added to freezeBuf ring-buffer (for instant defreeze drain).
    //       - NOT injected into TUN while freeze is active → enemy appears frozen.
    //   • All other sizes (damage, health, kills, inventory, etc.):
    //       - Always injected immediately → user's own state is always accurate.
    // ──────────────────────────────────────────────────────────────────────
    private void udpReceiveLoop(UdpSession sess, int srcIp, int srcPrt, int dstPrt, FileOutputStream tunOut) {
        byte[] buf = new byte[65535];
        try {
            while (running && !sess.socket.isClosed()) {
                DatagramPacket rp = new DatagramPacket(buf, buf.length);
                try { sess.socket.receive(rp); } catch (Exception e) { return; }
                int n = rp.getLength();
                if (n <= 0) continue;

                sess.lastTouch = System.currentTimeMillis();
                byte[] addr = rp.getAddress().getAddress();
                if (addr.length != 4) continue;

                // Learn which packet sizes form a steady stream (player position updates).
                boolean steadyStream = observeInboundSize(n);

                // FREEZE: inbound player updates (20-450 B) are held back; nothing is injected or
                // changed. With the optional "strictness" above 1, only sizes that repeat at least
                // that many times per second are held and everything else passes at once.
                if (isFreeze && n >= 20 && n <= 450 && steadyStream) {
                    int total = 28 + n;
                    byte[] ipPkt = new byte[total];
                    buildUdpIpPacket(ipPkt, rp.getData(), n,
                            readInt(addr, 0), dstPrt, srcIp, srcPrt);
                    if (freezeBufSize >= FREEZE_BUF_MAX) {
                        if (freezeBuf.poll() != null) freezeBufSize--;
                    }
                    freezeBuf.offer(ipPkt);
                    freezeBufSize++;
                    continue;
                }

                // All other packets: pass through immediately
                injectUdp(rp.getData(), n, readInt(addr, 0), dstPrt, srcIp, srcPrt, tunOut);
            }
        } catch (Exception ignored) {
        } finally { closeSocket(sess.socket); }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Packet helpers
    // ──────────────────────────────────────────────────────────────────────
    private static void buildUdpIpPacket(byte[] out, byte[] data, int dataLen,
                                          int srcIp, int srcPrt, int dstIp, int dstPrt) {
        int total = 28 + dataLen;
        out[0] = 0x45; out[1] = 0x00;
        writeShort(out, 2, total); writeShort(out, 4, 0);
        out[6] = 0x40; out[7] = 0x00; out[8] = 64; out[9] = 17;
        writeInt(out, 12, srcIp); writeInt(out, 16, dstIp);
        int ic = 0;
        for (int i = 0; i < 20; i += 2) ic += ((out[i] & 0xFF) << 8) | (out[i+1] & 0xFF);
        while ((ic >> 16) != 0) ic = (ic & 0xFFFF) + (ic >> 16);
        ic = ~ic & 0xFFFF;
        out[10] = (byte)(ic >> 8); out[11] = (byte)(ic & 0xFF);
        writeShort(out, 20, srcPrt); writeShort(out, 22, dstPrt);
        int udpLen = 8 + dataLen;
        out[24] = (byte)(udpLen >> 8); out[25] = (byte)(udpLen & 0xFF);
        out[26] = 0; out[27] = 0;
        System.arraycopy(data, 0, out, 28, dataLen);
    }

    private void injectUdp(byte[] data, int dataLen, int srcIp, int srcPrt,
                            int dstIp, int dstPrt, FileOutputStream tunOut) {
        int total = 28 + dataLen;
        byte[] pkt = new byte[total];
        buildUdpIpPacket(pkt, data, dataLen, srcIp, srcPrt, dstIp, dstPrt);
        synchronized (tunOut) {
            try { tunOut.write(pkt, 0, total); }
            catch (Exception e) { Log.w(TAG, "injectUdp: " + e.getMessage()); }
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  DNS helpers
    // ──────────────────────────────────────────────────────────────────────
    private boolean isAaaaQuery(byte[] d, int len) {
        if ((d[2] & 0x80) != 0) return false;
        if (((d[4] & 0xFF) << 8 | (d[5] & 0xFF)) < 1) return false;
        int pos = 12;
        while (pos < len) {
            int l = d[pos] & 0xFF;
            if (l == 0)             { pos++; break; }
            if ((l & 0xC0) == 0xC0) { pos += 2; break; }
            pos += 1 + l;
        }
        if (pos + 4 > len) return false;
        return ((d[pos] & 0xFF) << 8 | (d[pos+1] & 0xFF)) == 28;
    }

    private byte[] emptyAaaaReply(byte[] query, int len) {
        byte[] reply = new byte[len];
        System.arraycopy(query, 0, reply, 0, len);
        reply[2] = (byte)0x81; reply[3] = (byte)0x80;
        reply[6] = reply[7] = reply[8] = reply[9] = reply[10] = reply[11] = 0;
        return reply;
    }

    // ──────────────────────────────────────────────────────────────────────
    //  System DNS
    // ──────────────────────────────────────────────────────────────────────
    private List<String> resolveSystemDns() {
        List<String> dns = new ArrayList<>();
        try {
            ConnectivityManager cm = (ConnectivityManager) getSystemService(Context.CONNECTIVITY_SERVICE);
            if (cm != null && Build.VERSION.SDK_INT >= 23) {
                Network net = cm.getActiveNetwork();
                if (net != null) {
                    LinkProperties lp = cm.getLinkProperties(net);
                    if (lp != null)
                        for (InetAddress a : lp.getDnsServers()) {
                            String ip = a.getHostAddress();
                            if (ip != null && !ip.contains(":")) dns.add(ip);
                        }
                }
            }
        } catch (Exception ignored) {}
        if (!dns.contains("8.8.8.8")) dns.add("8.8.8.8");
        if (!dns.contains("8.8.4.4")) dns.add("8.8.4.4");
        return dns;
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Teardown / notification / helpers
    // ──────────────────────────────────────────────────────────────────────
    private void teardownTunnel() {
        for (UdpSession s : udpSessions.values()) closeSocket(s.socket);
        udpSessions.clear();
        for (TcpRelay r : tcpRelays.values()) r.kill();
        tcpRelays.clear();
        if (tunFd != null) { try { tunFd.close(); } catch (Exception ignored) {} tunFd = null; }
    }

    private void startForegroundNotification() {
        String ch = "signal_vpn";
        Notification notif;
        if (Build.VERSION.SDK_INT >= 26) {
            NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
            if (nm != null) nm.createNotificationChannel(
                new NotificationChannel(ch, "Signal Network", NotificationManager.IMPORTANCE_LOW));
            notif = new Notification.Builder(this, ch)
                .setContentTitle("Signal Pro").setContentText("شبكة آمنة نشطة")
                .setSmallIcon(android.R.drawable.ic_menu_manage).build();
        } else {
            notif = new Notification.Builder(this)
                .setContentTitle("Signal Pro").setContentText("شبكة آمنة نشطة")
                .setSmallIcon(android.R.drawable.ic_menu_manage).build();
        }
        startForeground(201, notif);
    }

    private static int readInt(byte[] b, int o) {
        return ((b[o]&0xFF)<<24)|((b[o+1]&0xFF)<<16)|((b[o+2]&0xFF)<<8)|(b[o+3]&0xFF);
    }
    private static int readUShort(byte[] b, int o) { return ((b[o]&0xFF)<<8)|(b[o+1]&0xFF); }
    private static void writeInt(byte[] b, int o, int v) {
        b[o]=(byte)(v>>24); b[o+1]=(byte)(v>>16); b[o+2]=(byte)(v>>8); b[o+3]=(byte)v;
    }
    private static void writeShort(byte[] b, int o, int v) { b[o]=(byte)(v>>8); b[o+1]=(byte)(v&0xFF); }
    private static byte[] intToBytes(int v) {
        return new byte[]{ (byte)(v>>24),(byte)(v>>16),(byte)(v>>8),(byte)v };
    }
    private static void closeSocket(DatagramSocket s) { try { if(s!=null) s.close(); } catch(Exception ignored){} }
    private static void safeClose(java.io.Closeable c) { try { if(c!=null) c.close(); } catch(Exception ignored){} }
}
