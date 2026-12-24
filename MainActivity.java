package com.durak.lan;

import android.app.Activity;
import android.os.Bundle;
import android.webkit.*;
import org.json.*;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

public class MainActivity extends Activity {
    static final int UDP = 47777, TCP = 47778;
    private WebView web;
    private final ExecutorService io = Executors.newCachedThreadPool();
    private final ExecutorService out = Executors.newSingleThreadExecutor();
    private final Map<Integer, Socket> peers = new ConcurrentHashMap<>();
    private final Map<String, String> found = new ConcurrentHashMap<>();
    private volatile ServerSocket server;
    private volatile DatagramSocket beacon;
    private volatile int gen, nextId;
    private volatile boolean scanning;

    @Override protected void onCreate(Bundle b) {
        super.onCreate(b);
        web = new WebView(this);
        web.getSettings().setJavaScriptEnabled(true);
        web.getSettings().setDomStorageEnabled(true);
        web.getSettings().setMediaPlaybackRequiresUserGesture(false);
        web.setWebChromeClient(new WebChromeClient());
        web.addJavascriptInterface(new Lan(), "LAN");
        setContentView(web);
        web.loadUrl("file:///android_asset/index.html");
    }

    @Override protected void onDestroy() {
        new Lan().stop();
        super.onDestroy();
    }

    private void emit(int g, String type, int id, String data) {
        runOnUiThread(() -> {
            if (g == gen) web.evaluateJavascript("btEvent(" + JSONObject.quote(type) + ","
                    + id + "," + JSONObject.quote(data) + ")", null);
        });
    }

    private void read(int g, int id, Socket s) {
        try (BufferedReader r = new BufferedReader(
                new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8))) {
            emit(g, "open", id, "");
            for (String line; (line = r.readLine()) != null; ) emit(g, "msg", id, line);
        } catch (IOException ignored) {
        }
        peers.remove(id, s);
        emit(g, "close", id, "");
    }

    class Lan {
        @JavascriptInterface public boolean host(String name) {
            int g = gen;
            try {
                ServerSocket ss = new ServerSocket(TCP);
                DatagramSocket ds = new DatagramSocket(UDP);
                server = ss;
                beacon = ds;
                io.execute(() -> {
                    try {
                        while (g == gen) {
                            Socket s = ss.accept();
                            int id = ++nextId;
                            peers.put(id, s);
                            io.execute(() -> read(g, id, s));
                        }
                    } catch (IOException ignored) { }
                });
                io.execute(() -> {
                    byte[] reply = ("DURAK!" + name).getBytes(StandardCharsets.UTF_8);
                    byte[] buf = new byte[64];
                    try {
                        while (g == gen) {
                            DatagramPacket p = new DatagramPacket(buf, buf.length);
                            ds.receive(p);
                            if (new String(buf, 0, p.getLength(), StandardCharsets.UTF_8).equals("DURAK?"))
                                ds.send(new DatagramPacket(reply, reply.length, p.getSocketAddress()));
                        }
                    } catch (IOException ignored) { }
                });
                return true;
            } catch (IOException e) {
                stop();
                return false;
            }
        }

        // Returns the last scan and starts the next one in the background.
        @JavascriptInterface public String list() {
            JSONArray a = new JSONArray();
            for (Map.Entry<String, String> e : found.entrySet()) {
                try {
                    a.put(new JSONObject().put("id", e.getKey()).put("name", e.getValue()));
                } catch (JSONException ignored) { }
            }
            if (!scanning) {
                scanning = true;
                io.execute(this::scan);
            }
            return a.toString();
        }

        private void scan() {
            Map<String, String> now = new HashMap<>();
            try (DatagramSocket ds = new DatagramSocket()) {
                ds.setBroadcast(true);
                ds.setSoTimeout(300);
                Set<InetAddress> targets = new HashSet<>();
                targets.add(InetAddress.getByName("255.255.255.255"));
                for (NetworkInterface n : Collections.list(NetworkInterface.getNetworkInterfaces()))
                    for (InterfaceAddress ia : n.getInterfaceAddresses())
                        if (ia.getBroadcast() != null) targets.add(ia.getBroadcast());
                byte[] q = "DURAK?".getBytes(StandardCharsets.UTF_8);
                for (InetAddress t : targets) {
                    try { ds.send(new DatagramPacket(q, q.length, t, UDP)); }
                    catch (IOException ignored) { }
                }
                byte[] buf = new byte[256];
                long end = System.currentTimeMillis() + 1200;
                while (System.currentTimeMillis() < end) {
                    DatagramPacket p = new DatagramPacket(buf, buf.length);
                    try { ds.receive(p); } catch (SocketTimeoutException e) { continue; }
                    String m = new String(buf, 0, p.getLength(), StandardCharsets.UTF_8);
                    if (m.startsWith("DURAK!"))
                        now.put(p.getAddress().getHostAddress(), m.substring(6));
                }
                found.keySet().retainAll(now.keySet());
                found.putAll(now);
            } catch (IOException ignored) {
            } finally {
                scanning = false;
            }
        }

        @JavascriptInterface public void join(String ip) {
            int g = gen;
            io.execute(() -> {
                try {
                    Socket s = new Socket();
                    s.connect(new InetSocketAddress(ip, TCP), 4000);
                    if (g != gen) { s.close(); return; }
                    peers.put(0, s);
                    read(g, 0, s);
                } catch (IOException e) {
                    emit(g, "error", 0, "Не удалось подключиться");
                }
            });
        }

        @JavascriptInterface public void send(int id, String msg) {
            Socket s = peers.get(id);
            if (s == null) return;
            out.execute(() -> {
                try {
                    s.getOutputStream().write((msg + "\n").getBytes(StandardCharsets.UTF_8));
                } catch (IOException ignored) { }
            });
        }

        @JavascriptInterface public void stop() {
            gen++;
            try { if (server != null) server.close(); } catch (IOException ignored) { }
            if (beacon != null) beacon.close();
            // close after queued messages are written
            List<Socket> old = new ArrayList<>(peers.values());
            peers.clear();
            found.clear();
            out.execute(() -> {
                for (Socket s : old) try { s.close(); } catch (IOException ignored) { }
            });
        }
    }
}
