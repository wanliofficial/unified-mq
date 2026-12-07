// Third-party DL/T 376.1 interop evidence driver.
//
// This file is NOT built inside our repo. `run.sh` clones the real, public
// github.com/turtlerrrrr/protocol376.1 at a pinned commit into an external
// cache dir (outside the repo tree), compiles it with its Maven dependencies,
// and runs this driver against the UNMODIFIED upstream codec. We add only this
// driver file; no upstream source is vendored or redistributed.
//
// Two directions are exercised through the upstream IProtocal API:
//   * ENCODE: the library builds genuine terminal->master frames for several
//     AFNs (Confirm / Deny / login / terminalTime / logout). Those byte
//     sequences are accepted by our dlt376_codec + real listener.
//   * DECODE: the library decodes the simplest of those frames back and
//     reports command + terminal address, agreeing with our decode of the
//     same wire bytes.
//
// Output is canonical JSON (sorted keys, 2-space indent) so run.sh can diff it
// byte-for-byte against the committed frame.json.
import com.sx.frontend.protocal376_1.*;
import java.nio.ByteBuffer;
import java.util.*;

public class Evidence {
    static String hex(byte[] b) {
        StringBuilder s = new StringBuilder();
        for (byte x : b) s.append(String.format("%02X", x));
        return s.toString();
    }

    static IProtocal manager() throws Exception {
        IProtocal p = ProtocalManagerFactory.getProtocalManager("rgm_376_1");
        CodecConfig cfg = p.getCodecConfig();
        cfg.setTerminalAddress("12345678");
        cfg.setProcessControl(false);
        cfg.setHaveTp(false);
        return p;
    }

    static String encode(IProtocal p, String cmd) throws Exception {
        Packet in = new Packet(cmd, new HashMap<String, Object>());
        BinPacket out = new BinPacket();
        p.encode(in, out);
        ByteBuffer bb = out.getByteBuffer();
        bb.flip();
        byte[] b = new byte[bb.remaining()];
        bb.get(b);
        return hex(b);
    }

    static Object decode(String h) {
        try {
            IProtocal p = manager();
            Packet out = new Packet();
            int r = p.decode(ByteBuffer.wrap(bytes(h)), out);
            Map<String, Object> m = new TreeMap<String, Object>();
            m.put("result", Integer.valueOf(r));
            m.put("command", out.getCommand());
            m.put("terminal_address", out.getTerminalAddress());
            return m;
        } catch (Exception e) {
            Map<String, Object> m = new TreeMap<String, Object>();
            m.put("error", e.getClass().getSimpleName());
            return m;
        }
    }

    static byte[] bytes(String s) {
        s = s.replaceAll("\\s", "");
        byte[] b = new byte[s.length() / 2];
        for (int i = 0; i < b.length; i++)
            b[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        return b;
    }

    // minimal canonical JSON serializer: TreeMap(s) print keys sorted.
    @SuppressWarnings("unchecked")
    static void json(StringBuilder sb, Object v, int indent) {
        String pad = repeat("  ", indent);
        String pad2 = repeat("  ", indent + 1);
        if (v == null) { sb.append("null"); return; }
        if (v instanceof String) { sb.append('"').append(((String) v).replace("\"", "\\\"")).append('"'); return; }
        if (v instanceof Number || v instanceof Boolean) { sb.append(v.toString()); return; }
        if (v instanceof Map) {
            Map<String, Object> m = (Map<String, Object>) v;
            if (m.isEmpty()) { sb.append("{}"); return; }
            sb.append("{\n");
            int i = 0, n = m.size();
            for (Map.Entry<String, Object> e : m.entrySet()) {
                sb.append(pad2).append('"').append(e.getKey()).append("\": ");
                json(sb, e.getValue(), indent + 1);
                if (++i < n) sb.append(',');
                sb.append('\n');
            }
            sb.append(pad).append('}');
            return;
        }
        sb.append('"').append(v.toString()).append('"');
    }

    static String repeat(String s, int n) { StringBuilder b = new StringBuilder(); for (int i = 0; i < n; i++) b.append(s); return b.toString(); }

    public static void main(String[] a) throws Exception {
        String[] cmds = {"Confirm", "Deny", "login", "logout", "terminalTime"};
        Map<String, Object> encoded = new TreeMap<String, Object>();
        Map<String, Object> decoded = new TreeMap<String, Object>();
        for (String c : cmds) {
            try {
                String h = encode(manager(), c);
                encoded.put(c, h);
                decoded.put(c, decode(h));
            } catch (Exception e) {
                encoded.put(c, "ERROR:" + e.getClass().getSimpleName());
            }
        }
        Map<String, Object> root = new TreeMap<String, Object>();
        root.put("codec", "com.sx.frontend.protocal376_1");
        root.put("decoded", decoded);
        root.put("encoded", encoded);
        root.put("library", "github.com/turtlerrrrr/protocol376.1");
        root.put("pin", "fab6207f77f5fe07cc66f049b414251498a36a3b");
        StringBuilder sb = new StringBuilder();
        json(sb, root, 0);
        sb.append('\n');
        System.out.print(sb.toString());
    }
}
