// Emits the deterministic evidence artifact consumed by run.sh:
//   (A) two DEVICE -> PLATFORM frames produced by the third-party C# library
//       github.com/SmallChi/JTNewEnergy (JTNE.Protocol), and
//   (B) the same library's own DESERIALIZER reading our pinned golden frames.
//
// Direction (A) is what our front end receives in production. Direction (B)
// proves the wire layout is not merely "whatever our codec happens to accept".
//
// Upstream is added as a ProjectReference by run.sh (UpstreamDir property); the
// driver lives in this repo, none of the upstream source is copied here.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using JTNE.Protocol;
using JTNE.Protocol.Enums;
using JTNE.Protocol.Extensions;
using JTNE.Protocol.MessageBody;

internal static class Program
{
    private static string Hex(byte[] bytes) =>
        bytes.ToHexString().ToUpperInvariant();

    private static JTNEHeaderPackage_Device Login()
    {
        var pkg = new JTNEHeaderPackage_Device
        {
            VIN = "123456789",
            AskId = JTNEAskId.CMD.ToByteValue(),
            MsgId = JTNEMsgId_Device.login.ToByteValue()
        };
        var body = new JTNE_0x01_Device
        {
            PDATime = DateTime.Parse("2019-01-22 23:55:56", CultureInfo.InvariantCulture),
            LoginNum = 1,
            BatteryLength = 0x04,
            SIM = "12345678998765432100",
            BatteryNos = new List<string> { "1234", "4567", "9870" }
        };
        pkg.Bodies = JTNESerializer_Device.Serialize(body);
        return pkg;
    }

    private static JTNEHeaderPackage_Device Logout()
    {
        var pkg = new JTNEHeaderPackage_Device
        {
            VIN = "123456789",
            AskId = JTNEAskId.CMD.ToByteValue(),
            MsgId = JTNEMsgId_Device.loginout.ToByteValue()
        };
        var body = new JTNE_0x04_Device
        {
            LogoutTime = DateTime.Parse("2019-01-22 23:55:56", CultureInfo.InvariantCulture),
            LogoutNum = 7
        };
        pkg.Bodies = JTNESerializer_Device.Serialize(body);
        return pkg;
    }

    private static void Main(string[] args)
    {
        var login = JTNESerializer_Device.Serialize(Login());
        var logout = JTNESerializer_Device.Serialize(Logout());

        var goldenLogin =
            ("232301FE313233343536373839000000000000000001002A" +
             "130116173738000131323334353637383939383736353433323130300304" +
             "313233343435363739383730FD").ToHexBytes();
        var goldenHeartbeat =
            "232307FE3132333435363738390000000000000000010000C9".ToHexBytes();

        var dl = JTNESerializer_Device.Deserialize<JTNEHeaderPackage_Device>(goldenLogin);
        var dlBody = JTNESerializer_Device.Deserialize<JTNE_0x01_Device>(dl.Bodies);
        var hb = JTNESerializer_Device.Deserialize<JTNEHeaderPackage_Device>(goldenHeartbeat);

        var sb = new StringBuilder();
        sb.Append("{\n");
        sb.Append("  \"library\": \"github.com/SmallChi/JTNewEnergy\",\n");
        sb.Append("  \"commit\": \"16c058c89d42f124f4653328c24fc74f6d9372e5\",\n");
        sb.Append("  \"device_to_platform\": {\n");
        sb.Append("    \"login_0x01\": \"").Append(Hex(login)).Append("\",\n");
        sb.Append("    \"logout_0x04\": \"").Append(Hex(logout)).Append("\"\n");
        sb.Append("  },\n");
        sb.Append("  \"decoded_by_library\": {\n");
        sb.Append("    \"login_0x01\": {\n");
        sb.Append("      \"vin\": \"").Append(dl.VIN).Append("\",\n");
        sb.Append("      \"msg_id\": ").Append(dl.MsgId).Append(",\n");
        sb.Append("      \"ask_id\": ").Append(dl.AskId).Append(",\n");
        sb.Append("      \"encrypt_method\": ").Append(dl.EncryptMethod).Append(",\n");
        sb.Append("      \"data_unit_length\": ").Append(dl.DataUnitLength).Append(",\n");
        sb.Append("      \"pda_time\": \"")
          .Append(dlBody.PDATime.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture))
          .Append("\",\n");
        sb.Append("      \"login_num\": ").Append(dlBody.LoginNum).Append(",\n");
        sb.Append("      \"sim\": \"").Append(dlBody.SIM).Append("\"\n");
        sb.Append("    },\n");
        sb.Append("    \"heartbeat_0x07\": {\n");
        sb.Append("      \"vin\": \"").Append(hb.VIN).Append("\",\n");
        sb.Append("      \"msg_id\": ").Append(hb.MsgId).Append(",\n");
        sb.Append("      \"ask_id\": ").Append(hb.AskId).Append(",\n");
        // The library leaves Bodies null for a zero-length data unit; recorded
        // as-is rather than papered over.
        sb.Append("      \"data_unit_length\": ").Append(hb.DataUnitLength).Append(",\n");
        sb.Append("      \"bodies_is_null\": ").Append(hb.Bodies == null ? "true" : "false").Append("\n");
        sb.Append("    }\n");
        sb.Append("  }\n");
        sb.Append("}\n");
        Console.Out.Write(sb.ToString());
    }
}
