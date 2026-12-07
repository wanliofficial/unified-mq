// Emits the deterministic evidence artifact consumed by run.sh:
//   (A) a terminal -> attachment-server frame produced by the third-party C#
//       library github.com/SmallChi/JTActiveSafety: the SECOND 6-byte chunk of
//       "alarm.xlsx" (offset 5). The golden vectors cover the first chunk and a
//       zero-length chunk, so this pins a non-zero offset;
//   (B) the same library's DESERIALIZER reading both of our pinned golden
//       attachment frames back, field by field.
//
// Direction (A) is what our front end receives in production. Direction (B)
// proves the 62-byte header layout (magic + 50-byte name + offset + length) is
// not merely "whatever our codec happens to accept".
//
// Upstream is added as a ProjectReference by run.sh (UpstreamDir property); the
// driver lives in this repo, none of the upstream source is copied here.
using System;
using System.Text;
using JTActiveSafety.Protocol;
using JTActiveSafety.Protocol.Extensions;

internal static class Program
{
    private static string Hex(byte[] bytes) =>
        bytes.ToHexString().Replace(" ", "").ToUpperInvariant();

    private static void AppendDecoded(StringBuilder sb, string key, JTActiveSafetyPackage p)
    {
        sb.Append("    \"").Append(key).Append("\": {\n");
        sb.Append("      \"fh_flag\": \"").Append(p.FH_Flag.ToString("X8")).Append("\",\n");
        sb.Append("      \"file_name\": \"").Append(p.FileName.TrimEnd('\0')).Append("\",\n");
        sb.Append("      \"file_name_field_bytes\": ").Append(p.FileName.Length).Append(",\n");
        sb.Append("      \"offset\": ").Append(p.Offset).Append(",\n");
        sb.Append("      \"length\": ").Append(p.Length).Append(",\n");
        sb.Append("      \"body\": \"").Append(Hex(p.Bodies)).Append("\"\n");
        sb.Append("    }");
    }

    private static void Main(string[] args)
    {
        // (A) genuine chunk the library encodes itself.
        var pkg = new JTActiveSafetyPackage
        {
            FileName = "alarm.xlsx",
            Offset = 5,
            Bodies = new byte[] { 6, 7, 8, 9, 10, 11 }
        };
        var encoded = JTActiveSafetySerializer.Serialize(pkg);

        // (B) our committed golden frames, read by the library.
        var goldenAlarm = "30316364616C61726D2E786C73780000000000000000000000000000000000000000000000000000000000000000000000000000000000000001000000050102030405".ToHexBytes();
        var goldenEmpty = "30316364656D7074792E62696E00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000".ToHexBytes();

        var alarm = JTActiveSafetySerializer.Deserialize(goldenAlarm);
        var empty = JTActiveSafetySerializer.Deserialize(goldenEmpty);

        var sb = new StringBuilder();
        sb.Append("{\n");
        sb.Append("  \"library\": \"github.com/SmallChi/JTActiveSafety\",\n");
        sb.Append("  \"commit\": \"c75e065d27426e30be804f36ec43cb2ce6f42b3c\",\n");
        sb.Append("  \"device_to_platform\": {\n");
        sb.Append("    \"chunk2_0x30316364\": \"").Append(Hex(encoded)).Append("\"\n");
        sb.Append("  },\n");
        sb.Append("  \"decoded_by_library\": {\n");
        AppendDecoded(sb, "golden_alarm_xlsx", alarm);
        sb.Append(",\n");
        AppendDecoded(sb, "golden_empty_bin", empty);
        sb.Append("\n  }\n");
        sb.Append("}\n");
        Console.Out.Write(sb.ToString());
    }
}
