// Emits the deterministic evidence artifact consumed by run.sh:
//   (A) an UPSTREAM platform-to-platform frame produced by the third-party C#
//       library github.com/SmallChi/JT809: business type 0x1200 (UP_EXG_MSG)
//       carrying sub-type 0x1201 (vehicle registration upload). The EncryptKey
//       is set to 0x5B5A5D5E so the library's own escaping emits every one of
//       the four escape pairs (5A01 5A02 5E01 5E02) on the wire;
//   (B) the same library's DESERIALIZER reading our pinned golden 0x1001 login
//       frame back, field by field.
//
// Direction (A) is what our front end receives in production. Direction (B)
// proves the wire layout is not merely "whatever our codec happens to accept".
//
// Upstream is added as a ProjectReference by run.sh (UpstreamDir property); the
// driver lives in this repo, none of the upstream source is copied here.
using System;
using System.Text;
using JT809.Protocol;
using JT809.Protocol.Enums;
using JT809.Protocol.Extensions;
using JT809.Protocol.MessageBody;
using JT809.Protocol.SubMessageBody;

internal static class Program
{
    private static string Hex(byte[] bytes) =>
        bytes.ToHexString().ToUpperInvariant();

    private static JT809Package Exg()
    {
        var pkg = new JT809Package
        {
            Header = new JT809Header
            {
                MsgSN = 1666,
                // 0x5B5A5D5E forces all four escape pairs in the header.
                EncryptKey = 0x5B5A5D5E,
                EncryptFlag = JT809Header_Encrypt.None,
                Version = new JT809Header_Version(1, 0, 0),
                BusinessType = JT809BusinessType.主链路车辆动态信息交换业务.ToUInt16Value(),
                MsgGNSSCENTERID = 20180920
            }
        };
        var bodies = new JT809_0x1200
        {
            VehicleNo = "粤A12345",
            VehicleColor = JT809VehicleColorType.黄色,
            SubBusinessType = JT809SubBusinessType.上传车辆注册信息.ToUInt16Value()
        };
        bodies.SubBodies = new JT809_0x1200_0x1201
        {
            PlateformId = "1111111111",
            ProducerId = "1111111111",
            TerminalId = "11111AA",
            TerminalModelType = "11111111",
            TerminalSimCode = "222222222222"
        };
        pkg.Bodies = bodies;
        return pkg;
    }

    private static void Main(string[] args)
    {
        var serializer = new JT809Serializer();

        var encoded = serializer.Serialize(Exg());
        var back = serializer.Deserialize(encoded);
        var backBody = (JT809_0x1200)back.Bodies;
        var backSub = (JT809_0x1200_0x1201)backBody.SubBodies;

        var goldenLogin = (
            "5B000000480000008510010133EFB8010000000000270F" +
            "0133EFB832303138303932303132372E302E302E31" +
            "00000000000000000000000000000000000000000000000329" +
            "6A915D").ToHexBytes();
        var g = serializer.Deserialize(goldenLogin);

        var sb = new StringBuilder();
        sb.Append("{\n");
        sb.Append("  \"library\": \"github.com/SmallChi/JT809\",\n");
        sb.Append("  \"commit\": \"4e3d2ce2c7bcdd914bdf8754201079dfe3b6a897\",\n");
        sb.Append("  \"device_to_platform\": {\n");
        sb.Append("    \"exg_0x1200_0x1201\": \"").Append(Hex(encoded)).Append("\"\n");
        sb.Append("  },\n");
        sb.Append("  \"decoded_by_library\": {\n");
        sb.Append("    \"exg_0x1200_0x1201\": {\n");
        sb.Append("      \"msg_length\": ").Append(back.Header.MsgLength).Append(",\n");
        sb.Append("      \"msg_sn\": ").Append(back.Header.MsgSN).Append(",\n");
        sb.Append("      \"business_type\": ").Append(back.Header.BusinessType).Append(",\n");
        sb.Append("      \"gnss_center_id\": ").Append(back.Header.MsgGNSSCENTERID).Append(",\n");
        sb.Append("      \"version\": \"").Append(back.Header.Version).Append("\",\n");
        sb.Append("      \"encrypt_flag\": \"").Append(back.Header.EncryptFlag).Append("\",\n");
        sb.Append("      \"encrypt_key\": ").Append(back.Header.EncryptKey).Append(",\n");
        sb.Append("      \"vehicle_no\": \"").Append(backBody.VehicleNo).Append("\",\n");
        sb.Append("      \"vehicle_color\": \"").Append(backBody.VehicleColor).Append("\",\n");
        sb.Append("      \"sub_business_type\": \"").Append(backBody.SubBusinessType.ToString("X4")).Append("\",\n");
        sb.Append("      \"data_length\": ").Append(backBody.DataLength).Append(",\n");
        sb.Append("      \"platform_id\": \"").Append(backSub.PlateformId).Append("\",\n");
        sb.Append("      \"producer_id\": \"").Append(backSub.ProducerId).Append("\",\n");
        sb.Append("      \"terminal_id\": \"").Append(backSub.TerminalId).Append("\",\n");
        sb.Append("      \"terminal_model_type\": \"").Append(backSub.TerminalModelType).Append("\",\n");
        sb.Append("      \"terminal_sim_code\": \"").Append(backSub.TerminalSimCode).Append("\"\n");
        sb.Append("    },\n");
        sb.Append("    \"golden_login_0x1001\": {\n");
        sb.Append("      \"msg_length\": ").Append(g.Header.MsgLength).Append(",\n");
        sb.Append("      \"msg_sn\": ").Append(g.Header.MsgSN).Append(",\n");
        sb.Append("      \"business_type\": ").Append(g.Header.BusinessType).Append(",\n");
        sb.Append("      \"gnss_center_id\": ").Append(g.Header.MsgGNSSCENTERID).Append(",\n");
        sb.Append("      \"version\": \"").Append(g.Header.Version).Append("\",\n");
        sb.Append("      \"encrypt_flag\": \"").Append(g.Header.EncryptFlag).Append("\",\n");
        sb.Append("      \"encrypt_key\": ").Append(g.Header.EncryptKey).Append(",\n");
        sb.Append("      \"user_id\": ").Append(((JT809_0x1001)g.Bodies).UserId).Append(",\n");
        sb.Append("      \"password\": \"").Append(((JT809_0x1001)g.Bodies).Password).Append("\",\n");
        sb.Append("      \"down_link_ip\": \"").Append(((JT809_0x1001)g.Bodies).DownLinkIP).Append("\",\n");
        sb.Append("      \"down_link_port\": ").Append(((JT809_0x1001)g.Bodies).DownLinkPort).Append("\n");
        sb.Append("    }\n");
        sb.Append("  }\n");
        sb.Append("}\n");
        Console.Out.Write(sb.ToString());
    }
}
