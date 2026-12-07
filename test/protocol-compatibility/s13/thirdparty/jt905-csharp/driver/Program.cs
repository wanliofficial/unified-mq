// Emits the deterministic evidence artifact consumed by run.sh:
//   (A) a DEVICE -> PLATFORM location report (0x0200) produced by the real
//       third-party C# library github.com/SmallChi/JT905, chosen so that the
//       message serial number 126 (0x007E) forces 7D/7E escaping on the wire;
//   (B) the same library's own DESERIALIZER reading that frame back AND
//       reading our pinned golden location vector.
//
// Upstream is added as a ProjectReference by run.sh (UpstreamDir property); the
// driver lives in this repo, none of the upstream source is copied here.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using JT905.Protocol;
using JT905.Protocol.Extensions;
using JT905.Protocol.Interfaces;
using JT905.Protocol.Internal;
using JT905.Protocol.MessageBody;

// JT905GlobalConfigBase is the library's public abstract config; the concrete
// DefaultGlobalConfig is internal, so the driver subclasses the base instead of
// borrowing the test assembly's InternalsVisibleTo grant.
internal sealed class DriverConfig : JT905GlobalConfigBase
{
    public override string ConfigId { get; protected set; } = "s13-conformance-driver";
}

internal static class Program
{
    private static string Hex(byte[] bytes) =>
        bytes.ToHexString().ToUpperInvariant();

    private static void Main(string[] args)
    {
        IJT905Config config = new DriverConfig();
        var serializer = new JT905Serializer(config);

        // (A) genuine terminal -> platform location report.
        var pkg = new JT905Package
        {
            Header = new JT905Header
            {
                MsgId = JT905.Protocol.Enums.JT905MsgId.位置信息汇报.ToUInt16Value(),
                ManualMsgNum = 126,
                ISU = "103456789012"
            }
        };
        var location = new JT905_0x0200
        {
            AlarmFlag = 1,
            GPSTime = DateTime.Parse("2021-10-15 21:10:10", CultureInfo.InvariantCulture),
            Lat = 12222222,
            Lng = 132444444,
            Speed = 60,
            Direction = 0,
            StatusFlag = 2,
            BasicLocationAttachData = new Dictionary<byte, JT905_0x0200_BodyBase>()
        };
        location.BasicLocationAttachData.Add(JT905Constants.JT905_0x0200_0x01,
                                            new JT905_0x0200_0x01 { Mileage = 100 });
        location.BasicLocationAttachData.Add(JT905Constants.JT905_0x0200_0x02,
                                            new JT905_0x0200_0x02 { Oil = 125 });
        pkg.Bodies = location;

        var encoded = serializer.Serialize(pkg);

        // (B) decode the frame the library just produced ...
        var back = serializer.Deserialize<JT905Package>(encoded);
        var backLoc = (JT905_0x0200)back.Bodies;

        // ... and decode our pinned golden location vector with the same code.
        var golden =
            ("7E020000271122334455660001" +
             "000000010000000200BA7F0E07E4F11C003C00" +
             "2110152110100104000004B00202006F0302006F" +
             "1C7E").ToHexBytes();
        var g = serializer.Deserialize<JT905Package>(golden);
        var gLoc = (JT905_0x0200)g.Bodies;

        var sb = new StringBuilder();
        sb.Append("{\n");
        sb.Append("  \"library\": \"github.com/SmallChi/JT905\",\n");
        sb.Append("  \"commit\": \"8fe20a5ad02ae92dba09710801c4605214f9f464\",\n");
        sb.Append("  \"device_to_platform\": {\n");
        sb.Append("    \"location_0x0200\": \"").Append(Hex(encoded)).Append("\"\n");
        sb.Append("  },\n");
        sb.Append("  \"decoded_by_library\": {\n");
        sb.Append("    \"location_0x0200\": {\n");
        sb.Append("      \"msg_id\": ").Append(back.Header.MsgId).Append(",\n");
        sb.Append("      \"data_length\": ").Append(back.Header.DataLength).Append(",\n");
        sb.Append("      \"isu\": \"").Append(back.Header.ISU).Append("\",\n");
        sb.Append("      \"msg_num\": ").Append(back.Header.MsgNum).Append(",\n");
        sb.Append("      \"alarm_flag\": ").Append(backLoc.AlarmFlag).Append(",\n");
        sb.Append("      \"gps_time\": \"")
          .Append(backLoc.GPSTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture))
          .Append("\",\n");
        sb.Append("      \"lat\": ").Append(backLoc.Lat).Append(",\n");
        sb.Append("      \"lng\": ").Append(backLoc.Lng).Append(",\n");
        sb.Append("      \"speed\": ").Append(backLoc.Speed).Append(",\n");
        sb.Append("      \"direction\": ").Append(backLoc.Direction).Append(",\n");
        sb.Append("      \"status_flag\": ").Append(backLoc.StatusFlag).Append(",\n");
        sb.Append("      \"mileage\": ")
          .Append(((JT905_0x0200_0x01)backLoc.BasicLocationAttachData[JT905Constants.JT905_0x0200_0x01]).Mileage)
          .Append(",\n");
        sb.Append("      \"oil\": ")
          .Append(((JT905_0x0200_0x02)backLoc.BasicLocationAttachData[JT905Constants.JT905_0x0200_0x02]).Oil)
          .Append("\n");
        sb.Append("    },\n");
        sb.Append("    \"golden_location_0x0200\": {\n");
        sb.Append("      \"msg_id\": ").Append(g.Header.MsgId).Append(",\n");
        sb.Append("      \"data_length\": ").Append(g.Header.DataLength).Append(",\n");
        sb.Append("      \"isu\": \"").Append(g.Header.ISU).Append("\",\n");
        sb.Append("      \"msg_num\": ").Append(g.Header.MsgNum).Append(",\n");
        sb.Append("      \"alarm_flag\": ").Append(gLoc.AlarmFlag).Append(",\n");
        sb.Append("      \"gps_time\": \"")
          .Append(gLoc.GPSTime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture))
          .Append("\",\n");
        sb.Append("      \"lat\": ").Append(gLoc.Lat).Append(",\n");
        sb.Append("      \"lng\": ").Append(gLoc.Lng).Append(",\n");
        sb.Append("      \"speed\": ").Append(gLoc.Speed).Append(",\n");
        sb.Append("      \"status_flag\": ").Append(gLoc.StatusFlag).Append(",\n");
        sb.Append("      \"attach_count\": ").Append(gLoc.BasicLocationAttachData.Count).Append("\n");
        sb.Append("    }\n");
        sb.Append("  }\n");
        sb.Append("}\n");
        Console.Out.Write(sb.ToString());
    }
}
