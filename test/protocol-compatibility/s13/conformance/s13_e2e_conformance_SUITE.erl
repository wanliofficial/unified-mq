%% @doc End-to-end replay of the golden vectors through the REAL listeners.
%%
%% The conformance scaffold (conformance_golden / results/golden_vectors.json)
%% pins the server-side wire contract as golden vectors for the original six S13
%% front-ends (SL651, HJ 212, DL/T 376, DL/T 645, JT/T 808, JT/T 1078) plus the
%% four P6-P9 additions (JT/T 809, JT/T 905, GB/T 32960, JTActiveSafety
%% attachment). The freshness guard (s13_conformance_golden_SUITE) proves the
%% codecs still reproduce it. Both are codec-level: they never touch a socket.
%% The per-app listener suites exercise the socket path, but each with its OWN
%% hardcoded samples, so nothing replays the ARTIFACT's exact bytes through a
%% live listener.
%%
%% This suite closes that gap. For every golden vector it runs the exact path a
%% third-party terminal will: boot the real kernel + the protocol front end on
%% an ephemeral port, subscribe a live subscriber to the vector's `destination`,
%% send the vector's exact `inbound_hex` bytes, and assert that:
%%
%%   * a frame is published to that exact `destination` topic, with the exact
%%     `expected_payload_hex` body a subscriber receives (not merely "some
%%     binary body" -- a wrong or empty body fails, not just a wrong topic),
%%   * and for the two replying families (SL651, HJ 212) the exact
%%     `outbound_reply_hex` bytes come back on the wire; for the publish-only
%%     families no reply is sent.
%%
%% If the shipped codecs/listeners drift from what golden_vectors.json promises
%% a client, this fails -- not the codec unit tests.
%%
%% NOT a full third-party client session. This is primarily server-side evidence:
%% the server honours the contract it publishes. Ten cases bring real public
%% third-party implementations in:
%%   * jt808_thirdparty_go -- github.com/flash520/jtt808 (Go) encodes a genuine
%%     0x0200 location report; we replay its byte-exact output (UPLINK only).
%%   * hj212_thirdparty_go -- github.com/flash520/hj212 (Go) encodes a genuine
%%     CN=2011 upload AND its own decoder/CRCCheckout accepts our CN=9014 reply
%%     (BIDIRECTIONAL). Building this evidence is also what exposed a real CRC
%%     bug in hj212_codec (canonical Modbus vs the standard's (crc>>8)^byte), now
%%     fixed -- see ../thirdparty/hj212-go/.
%%   * jt1078_thirdparty_go -- github.com/cuteLittleDevil/go-jt808/protocol/jt1078
%%     (Go, a DIFFERENT author from the JT/T 808 lib) encodes a genuine G.711A
%%     audio media frame; we replay its byte-exact output (UPLINK only).
%%   * dlt645_thirdparty_py -- the Python `dlt645` v3.2.0 lib builds a genuine
%%     METER-SIDE response (0x91, "read data" answer) -- the CORRECT direction
%%     for a master/slave meter family our collecting front end RECEIVES; it also
%%     reproduces our golden frame and independently decodes it (UPLINK only).
%%   * sl651_thirdparty_go -- github.com/comger/sl651 (Go) builds a genuine
%%     terminal->central timing report (0x31) our codec+listener accept, AND
%%     parses our golden uplink frame agreeing on station/function/body
%%     (BIDIRECTIONAL). See ../thirdparty/sl651-go/.
%%   * dlt376_thirdparty_java -- github.com/turtlerrrrr/protocol376.1 (Java)
%%     builds genuine terminal->master frames for several AFNs (Confirm/Deny/
%%     login/logout/terminalTime) our codec+listener accept, AND decodes the
%%     simple ones back agreeing on the wire bytes (BIDIRECTIONAL). See
%%     ../thirdparty/dlt376-java/.
%%   * jt809_thirdparty_csharp -- SmallChi/JT809 (C#) encodes 0x1200 carrying
%%     0x1201 with all four escape pairs on the wire; replayed UPLINK only.
%%   * jt905_thirdparty_csharp -- SmallChi/JT905 (C#) encodes 0x0200 with serial
%%     126 forcing 7D/7E escaping; replayed UPLINK only.
%%   * jt32960_thirdparty_csharp -- SmallChi/JTNewEnergy (C#) encodes a 0x04
%%     logout frame (a message the golden set does not otherwise cover);
%%     replayed UPLINK only.
%%   * jtactive_thirdparty_csharp -- SmallChi/JTActiveSafety (C#) encodes the
%%     SECOND chunk (offset=5) of alarm.xlsx, where the golden set only covers
%%     offset=0; replayed UPLINK only.
%% All ten are codecs, not a full terminal SDK session, and each covers only
%% its one protocol. Together they cover all ten non-serial families with
%% third-party implementation evidence -- the first six from third-party
%% libraries independent of our codecs, the four P6-P9 ones only as a
%% byte-for-byte cross-check against our modelling reference (the SmallChi C#
%% libraries), which is NOT independent-implementation evidence.
%% It also does NOT re-prove codec decode/round-trip -- that is the freshness
%% guard's job.
-module(s13_e2e_conformance_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [sl651, hj212, dlt376, dlt645, jt808, jt1078, jt809, jt905, jt32960,
          jtactive, jt808_thirdparty_go, hj212_thirdparty_go,
          jt1078_thirdparty_go, dlt645_thirdparty_py, sl651_thirdparty_go,
          dlt376_thirdparty_java, jt32960_thirdparty_csharp,
          jt905_thirdparty_csharp, jt809_thirdparty_csharp,
          jtactive_thirdparty_csharp].

init_per_suite(Config) ->
    %% Load every kernel/proto app up front so per-case set_env overrides the
    %% loaded app.src environment rather than being replaced when the .app file
    %% is loaded by ensure_all_started later.
    lists:foreach(fun(A) -> _ = application:load(A) end, apps()),
    Config.

end_per_suite(_) -> ok.

init_per_testcase(_Case, Config) -> Config.
end_per_testcase(_Case, _Config) -> stop_all(), ok.

apps() ->
    [broker_storage, broker_router, broker_queue, broker_subscription,
     broker_retain, broker_event, broker_security,
     broker_proto_sl651, broker_proto_hj212, broker_proto_dlt376,
     broker_proto_dlt645, broker_proto_jt808, broker_proto_jt1078,
     broker_proto_jt809, broker_proto_jt905, broker_proto_jt32960,
     broker_proto_jtactive].

app_for(sl651)   -> broker_proto_sl651;
app_for(hj212)   -> broker_proto_hj212;
app_for(dlt376)  -> broker_proto_dlt376;
app_for(dlt645)  -> broker_proto_dlt645;
app_for(jt808)   -> broker_proto_jt808;
app_for(jt1078)  -> broker_proto_jt1078;
app_for(jt809)   -> broker_proto_jt809;
app_for(jt905)   -> broker_proto_jt905;
app_for(jt32960) -> broker_proto_jt32960;
app_for(jtactive) -> broker_proto_jtactive.

%%%_* Per-protocol test cases ------------------------------------------------

%% SL651: timing_etx and ascii_etx are single ETX frames that publish + emit an
%% EOT confirm. m3_packet_reassembly is ONE M3 fragment -- it must NOT publish
%% until reassembled, but the connection must stay usable.
sl651(Config) ->
    replay_each(sl651, [<<"timing_etx">>, <<"ascii_etx">>], Config),
    replay_sl651_m3(Config).

%% HJ 212: upload (A-bit set) publishes + answers CN=9014; noack (A-bit clear)
%% and multi (A-bit clear) publish but do not answer.
hj212(Config) ->
    replay_each(hj212, [<<"upload_cn2011_flag5">>, <<"noack_cn2011_flag4">>,
                        <<"multi_cn2051_flag6">>], Config).

%% DL/T 376.1: publish-only, both length modes.
dlt376(Config) ->
    replay_each(dlt376, [<<"synth_l8">>, <<"synth_l16">>], Config).

%% DL/T 645-2007: publish-only, three control codes.
dlt645(Config) ->
    replay_each(dlt645, [<<"read_data">>, <<"read_addr">>, <<"read_response">>],
                Config).

%% JT/T 808: two single frames publish directly; the split pair only publishes
%% once, when both halves arrive.
jt808(Config) ->
    replay_each(jt808, [<<"loc_2013">>, <<"loc_2019">>], Config),
    replay_jt808_split(Config).

%% JT/T 1078: ingest-only media frames; a partial frame is flushed when the
%% socket closes, so send then close then expect exactly one publish.
jt1078(Config) ->
    replay_each(jt1078, [<<"video_p">>, <<"audio">>, <<"transparent">>], Config).

%% JT/T 809 (P6): ingest-only. The 2011 login and the config-explicit 2019
%% frame both publish their opaque body; no reply is sent.
jt809(Config) ->
    replay_each(jt809, [<<"login_2011">>, <<"time_header_2019">>], Config).

%% JT/T 905 (P7): ingest-only location and an escaped 0x0700 frame.
jt905(Config) ->
    replay_each(jt905, [<<"location_0200">>, <<"escaping_0700">>], Config).

%% GB/T 32960 (P8): ingest-only heartbeat and login.
jt32960(Config) ->
    replay_each(jt32960, [<<"heartbeat_07">>, <<"login_01">>], Config).

%% JTActiveSafety (P9): ingest-only attachment chunks. The zero-length chunk is
%% header-only and still publishes an empty body on `jtactive/<file-name>'.
jtactive(Config) ->
    replay_each(jtactive, [<<"attachment_alarm_xlsx">>,
                           <<"attachment_empty_bin">>], Config).

%% The ONE case where a real THIRD-PARTY implementation participates. A public
%% Go JT/T 808 library (github.com/flash520/jtt808 v0.0.1) encodes a genuine
%% 0x0200 location report -- exactly the uplink a real vehicle terminal sends.
%% We replay its byte-exact output through the real listener and assert the
%% published body equals the library's 28-byte 0x0200 body byte-for-byte.
%%
%% The bytes below are pinned from that library; provenance + reproducibility
%% live in ../thirdparty/jt808-go/ (main.go encodes them, run.sh diffs the
%% committed frame.json). Pinning them here (rather than reading a file) keeps
%% the suite hermetic: no Go, no network, no path juggling at CT time -- yet the
%% third-party frame is now a regression guard, because if our codec/publish path
%% ever stops accepting it, rebar3 ct goes red.
%%
%% Scope is honest: this is JT/T 808 UPLINK only. The other five families remain
%% first-party-only evidence (see conformance/README.md).
jt808_thirdparty_go(Config) ->
    InboundHex = <<"7e0200001c0139123456780001000000000000"
                   "00000254fa0006ebe74000640258005a26120716"
                   "3000b87e">>,
    BodyHex = <<"00000000000000000254fa0006ebe740006402"
                "58005a261207163000">>,
    Dest = <<"jt808/013912345678/0200">>,
    {Port, _} = boot(jt808, <<"thirdparty_go">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        assert_deliver(jt808, <<"thirdparty_go">>, Dest, BodyHex),
        assert_no_reply(jt808, <<"thirdparty_go">>, S),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% The SECOND real third-party implementation case -- and this one is
%% BIDIRECTIONAL. A public Go HJ 212 library (github.com/flash520/hj212 v0.0.6)
%% encodes a genuine CN=2011 real-time-data upload (ST=32, A-bit set). Two things
%% are asserted:
%%   1. our codec + live listener accept its byte-exact frame and publish its
%%      140-byte data segment to hj212/010000A8900016F000169DC0/2011;
%%   2. our CN=9014 reply is byte-exact the frame the library's OWN decoder +
%%      CRCCheckout accept (proven in ../thirdparty/hj212-go/run.sh: crc_ok=true).
%%
%% This case is also what exposed a real bug: our crc16 used canonical Modbus,
%% while HJ 212-2017 appendix A uses (crc>>8)^byte. The library's frame -- and
%% the standard's own worked example -- were rejected until we fixed
%% hj212_codec:crc16/1 and recomputed every pinned sample CRC.
%%
%% Bytes pinned from the library; provenance/reproducibility in
%% ../thirdparty/hj212-go/ (main.go encodes, run.sh diffs frame.json AND checks
%% the reply's CRC with the third-party decoder). Scope: HJ 212 CN=2011 upload ->
%% CN=9014 ack only.
hj212_thirdparty_go(Config) ->
    InboundHex = <<"232330313430514e3d32303234303130313132333034353030303b53"
                   "543d33323b434e3d323031313b50573d3132333435363b4d4e3d3031"
                   "303030304138393030303136463030303136394443303b466c61673d"
                   "353b43503d26264461746154696d653d323032343031303131323330"
                   "34353b6132313030312d4176673d32352e342c6132313030312d466c"
                   "61673d4e2626304534300d0a">>,
    SegmentHex = <<"514e3d32303234303130313132333034353030303b53543d33323b43"
                   "4e3d323031313b50573d3132333435363b4d4e3d3031303030304138"
                   "393030303136463030303136394443303b466c61673d353b43503d26"
                   "264461746154696d653d32303234303130313132333034353b613231"
                   "3030312d4176673d32352e342c6132313030312d466c61673d4e2626">>,
    ReplyHex = <<"232330303837514e3d32303234303130313132333034353030303b53"
                 "543d33323b434e3d393031343b50573d3132333435363b4d4e3d3031"
                 "303030304138393030303136463030303136394443303b466c61673d"
                 "343b43503d26262626393234310d0a">>,
    Dest = <<"hj212/010000A8900016F000169DC0/2011">>,
    {Port, _} = boot(hj212, <<"thirdparty_go">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        Got = recv(S),
        ?assertEqual({hj212, thirdparty_go, reply, binary:decode_hex(ReplyHex)},
                     {hj212, thirdparty_go, reply, Got}),
        assert_deliver(hj212, <<"thirdparty_go">>, Dest, SegmentHex),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% The THIRD real third-party implementation case: JT/T 1078 (ingest-only media).
%% A public Go library (github.com/cuteLittleDevil/go-jt808/protocol/jt1078 -- a
%% DIFFERENT author from the JT/T 808 evidence above) encodes a genuine
%% single-packet atomic G.711A audio frame. We replay its byte-exact output
%% through the real listener. JT/T 1078 is ingest-only and flushes a partial
%% media frame only on close, so we send then close then assert exactly one
%% publish: the 8 opaque media bytes the library encoded must arrive verbatim on
%% jt1078/013912345678/01.
%%
%% Bytes pinned from the library; provenance/reproducibility in
%% ../thirdparty/jt1078-go/ (main.go encodes, run.sh diffs frame.json).
%% Scope: JT/T 1078 audio frame uplink only (video frames use the same header
%% plus 4 bytes of interval fields, already covered by the golden vectors).
jt1078_thirdparty_go(Config) ->
    InboundHex = <<"303163648106000701391234567801300000018fce3c280000080001020304050607">>,
    BodyHex = <<"0001020304050607">>,
    Dest = <<"jt1078/013912345678/01">>,
    {Port, _} = boot(jt1078, <<"thirdparty_go">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        gen_tcp:close(S),
        assert_deliver(jt1078, <<"thirdparty_go">>, Dest, BodyHex)
    after
        stop_all()
    end.

%% The FOURTH real third-party implementation case -- and the FIRST for a
%% master/slave (meter/telemetry) family, in the CORRECT direction. A public
%% Python library `dlt645` v3.2.0 (Apache-2.0) builds a genuine METER-SIDE
%% response frame (control 0x91, a "read data" answer) -- exactly the frame our
%% collecting front end RECEIVES from a meter. We replay its byte-exact output
%% through the real listener. DL/T 645 here is uplink-landing only (it never
%% answers, ADR-042 D4), so we send then assert the published data equals the
%% library's decoded data byte-for-byte and that nothing is replied.
%%
%% Bytes pinned from the library; provenance/reproducibility in
%% ../thirdparty/dlt645-py/ (main.py builds, run.sh diffs frame.json). The same
%% Python library also byte-reproduces our committed golden `read_response` and
%% independently deserializes it (see that frame.json), so both encoders and
%% both decoders are shown to agree -- not just one direction.
%% Scope: DL/T 645-2007 meter response (0x91) uplink only.
dlt645_thirdparty_py(Config) ->
    %% meter 010203040506 answering a read with decoded energy 34 12 00 00;
    %% on the wire address is reversed (060504030201) and data is +0x33
    %% (67453333), checksum 8C.
    InboundHex = <<"68060504030201689104674533338c16">>,
    PayloadHex = <<"34120000">>,
    Dest = <<"dlt645/010203040506">>,
    {Port, _} = boot(dlt645, <<"thirdparty_py">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        assert_deliver(dlt645, <<"thirdparty_py">>, Dest, PayloadHex),
        assert_no_reply(dlt645, <<"thirdparty_py">>, S),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% The FIFTH real third-party implementation case: SL651-2014. A real, public
%% Go codec (github.com/comger/sl651, codec in its internal/sl651 package) builds
%% a genuine terminal->central timing report (function 0x31) whose wire bytes our
%% sl651_codec + real listener accept. The same library ALSO parses our committed
%% golden uplink frame and agrees on station/function/body (see
%% ../thirdparty/sl651-go/), so interop is shown in both directions.
%%
%% The library stamps the real send-time and a random serial into the opaque
%% body, so its output is NOT byte-reproducible run to run; run.sh therefore
%% diffs deterministic structural fields + the golden decode, and this case pins
%% ONE captured library-built sample. Our codec treats the body as opaque and
%% publishes it verbatim, so the assertion is exact for the pinned sample.
%% Scope: SL651-2014 terminal->central timing report (0x31) uplink only.
sl651_thirdparty_go(Config) ->
    %% One captured comger/sl651 BuildMessage("3031323334", 0x31, ...) output;
    %% body is the 34 opaque bytes the library produced.
    InboundHex = <<"7e7e013031323334a0003100220234e3261207161628f1f1"
                   "303132333450f0f02612071616221900012239210000025203b53f">>,
    BodyHex = <<"34E3261207161628F1F1303132333450F0F0"
                "26120716162219000122392100000252">>,
    Dest = <<"sl651/3031323334/31">>,
    {Port, _} = boot(sl651, <<"thirdparty_go">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        assert_deliver(sl651, <<"thirdparty_go">>, Dest, BodyHex),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% The SIXTH real third-party implementation case: DL/T 376.1. A real, public
%% Java library (github.com/turtlerrrrr/protocol376.1, pinned fab6207f) builds
%% genuine terminal->master frames for several AFNs; this case replays one: a
%% 20-byte Confirm (AFN=0) frame whose 6-byte user data our dlt376_codec + real
%% listener accept and publish to dlt376/341278562C. The same library also
%% decodes Confirm/Deny/login/logout back and reports the same wire bytes (see
%% ../thirdparty/dlt376-java/), so interop is bidirectional.
%%
%% Honest boundary: the library renders the A1/A2 address low-byte-first, so its
%% logical terminalAddress "12345678" appears on the wire as 34 12 78 56 (plus
%% A3=2C). Our front-end publishes the RAW address bytes (dlt376/341278562C);
%% both agree at the byte level. Scope: DL/T 376.1 ingest-only, no reply.
dlt376_thirdparty_java(Config) ->
    InboundHex = <<"68330033006840341278562C006100000100E216">>,
    BodyHex = <<"006100000100">>,
    Dest = <<"dlt376/341278562C">>,
    {Port, _} = boot(dlt376, <<"thirdparty_java">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        assert_deliver(dlt376, <<"thirdparty_java">>, Dest, BodyHex),
        assert_no_reply(dlt376, <<"thirdparty_java">>, S),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% GB/T 32960 vehicle LOGOUT (0x04) encoded by the real third-party C# library
%% github.com/SmallChi/JTNewEnergy (JTNE.Protocol, MIT, pinned commit 16c058c)
%% -- see ../thirdparty/jt32960-csharp/, whose frame.json this case replays.
%%
%% Boundary stated plainly: our jt32960_codec was MODELED on this library, so
%% this is a byte-level cross-check against the reference implementation, not
%% an independent implementation. It is still the first evidence that a
%% non-Erlang implementation produces a frame our front end accepts, and it
%% covers 0x04 (logout), which the golden vectors do not.
jt32960_thirdparty_csharp(Config) ->
    %% 2019-01-22 23:55:56 + logout serial 7, VIN "123456789".
    InboundHex = <<"232304FE3132333435363738390000000000000000010008"
                   "1301161737380007D9">>,
    BodyHex = <<"1301161737380007">>,
    Dest = <<"jt32960/123456789/04">>,
    {Port, _} = boot(jt32960, <<"thirdparty_csharp">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        assert_deliver(jt32960, <<"thirdparty_csharp">>, Dest, BodyHex),
        assert_no_reply(jt32960, <<"thirdparty_csharp">>, S),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% JT/T 905 0x0200 location report encoded by the real third-party C# library
%% github.com/SmallChi/JT905 (MIT, pinned commit 8fe20a5) -- see
%% ../thirdparty/jt905-csharp/. The message serial 126 (0x007E) forces the
%% 7D/7E escaping on the wire, so this also exercises the unescape path.
%%
%% Same honest boundary as the GB/T 32960 case: our jt905_codec was MODELED on
%% this library, so it is a byte-level cross-check against the reference
%% implementation, not an independent one.
jt905_thirdparty_csharp(Config) ->
    InboundHex = <<"7E02000023103456789012007D02"
                   "000000010000000200BA7F0E07E4F11C003C00"
                   "2110152110100104000000640202007D01347E">>,
    BodyHex = <<"000000010000000200BA7F0E07E4F11C003C00"
                "2110152110100104000000640202007D">>,
    Dest = <<"jt905/103456789012/0200">>,
    {Port, _} = boot(jt905, <<"thirdparty_csharp">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        assert_deliver(jt905, <<"thirdparty_csharp">>, Dest, BodyHex),
        assert_no_reply(jt905, <<"thirdparty_csharp">>, S),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% JT/T 809 0x1200 (UP_EXG_MSG) carrying sub-type 0x1201 (vehicle registration
%% upload), encoded by the real third-party C# library github.com/SmallChi/JT809
%% (MIT, pinned commit 4e3d2ce) -- see ../thirdparty/jt809-csharp/. Its
%% EncryptKey is 0x5B5A5D5E, so the library's own escaping emits all four pairs
%% (5A01 5A02 5E01 5E02) and this case exercises unescape + re-escape.
%%
%% Same honest boundary as above: our jt809_codec was MODELED on this library, so
%% it is a byte-level cross-check against the reference implementation, not an
%% independent one.
jt809_thirdparty_csharp(Config) ->
    InboundHex = <<"5B000000730000068212000133EFB8010000005A015A025E015E02D4C141"
                   "3132333435000000000000000000000000000212010000003D3131313131"
                   "313131313100313131313131313131310031313131313131310000000000"
                   "0000000000000031313131314141323232323232323232323232BD7F5D">>,
    BodyHex = <<"D4C1413132333435000000000000000000000000000212010000003D3131"
                "313131313131313100313131313131313131310031313131313131310000"
                "0000000000000000000031313131314141323232323232323232323232">>,
    Dest = <<"jt809/0133EFB8/1200">>,
    {Port, _} = boot(jt809, <<"thirdparty_csharp">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        assert_deliver(jt809, <<"thirdparty_csharp">>, Dest, BodyHex),
        assert_no_reply(jt809, <<"thirdparty_csharp">>, S),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% JT/T active-safety attachment second chunk (offset 5) of "alarm.xlsx",
%% encoded by the real third-party C# library github.com/SmallChi/JTActiveSafety
%% (MIT, pinned commit c75e065) -- see ../thirdparty/jtactive-csharp/.
%%
%% Same honest boundary: our jtactive_codec was MODELED on this library, so it is
%% a byte-level cross-check against the reference implementation, not an
%% independent one. The golden vectors only cover offset 0 and a zero-length
%% chunk; this case pins a non-zero offset.
jtactive_thirdparty_csharp(Config) ->
    InboundHex = <<"30316364616C61726D2E786C737800000000000000000000000000000000"
                   "000000000000000000000000000000000000000000000000000000050000"
                   "0006060708090A0B">>,
    BodyHex = <<"060708090A0B">>,
    Dest = <<"jtactive/alarm.xlsx">>,
    {Port, _} = boot(jtactive, <<"thirdparty_csharp">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, binary:decode_hex(InboundHex)),
        assert_deliver(jtactive, <<"thirdparty_csharp">>, Dest, BodyHex),
        assert_no_reply(jtactive, <<"thirdparty_csharp">>, S),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%%%_* Generic single-frame replay -------------------------------------------

replay_each(Proto, Variants, Config) ->
    Vs = maps:get(Proto, conformance_golden:vectors()),
    lists:foreach(fun(VN) -> replay_single(Proto, VN, maps:get(VN, Vs), Config) end,
                  Variants).

%% Boot a fresh kernel + listener, subscribe to the vector's destination, send
%% its exact inbound bytes, then assert publish + (reply | no-reply).
replay_single(Proto, VName, V, Config) ->
    Dest = dest(V),
    {Port, _DataDir} = boot(Proto, VName, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, inbound(V)),
        case reply(V) of
            none ->
                %% JT/T 1078 flushes a partial media frame only on close.
                case Proto of
                    jt1078 -> gen_tcp:close(S);
                    _ -> ok
                end,
                assert_deliver(Proto, VName, Dest, payload_hex(V)),
                case Proto of
                    jt1078 -> ok;
                    _ -> assert_no_reply(Proto, VName, S)
                end;
            Expected ->
                Got = recv(S),
                ?assertEqual({Proto, VName, Expected}, {Proto, VName, Got}),
                gen_tcp:close(S),
                assert_deliver(Proto, VName, Dest, payload_hex(V))
        end
    after
        stop_all()
    end.

%% SL651 m3_packet_reassembly: the golden sample is a single M3 fragment. It
%% must not publish and must not answer, but the connection must remain usable
%% (a following complete ETX frame is still confirmed with EOT).
replay_sl651_m3(Config) ->
    Vs = maps:get(sl651, conformance_golden:vectors()),
    V = maps:get(<<"m3_packet_reassembly">>, Vs),
    Timing = maps:get(<<"timing_etx">>, Vs),
    Dest = dest(V),
    {Port, _} = boot(sl651, <<"m3_packet_reassembly">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, inbound(V)),
        %% The lone M3 fragment does not publish (reassembly incomplete) ...
        assert_no_deliver(sl651, <<"m3_packet_reassembly">>, Dest, 600),
        %% ... but the conn DOES answer it (an ACK/NAK built in sl651_conn, not
        %% the codec -- which is why the artifact records reply=null for M3).
        {ok, M3Reply, <<>>} = sl651_codec:decode(recv(S)),
        ?assertEqual(down, maps:get(direction, M3Reply)),
        %% The lone fragment left the connection healthy: a full frame still
        %% publishes and is confirmed.
        ok = gen_tcp:send(S, inbound(Timing)),
        ?assertEqual(reply(Timing), recv(S)),
        assert_deliver(sl651, <<"timing_etx_after_m3">>, Dest, payload_hex(Timing)),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%% JT/T 808 split: neither half publishes alone; both together reassemble into
%% exactly one publish on the destination.
replay_jt808_split(Config) ->
    Vs = maps:get(jt808, conformance_golden:vectors()),
    A = maps:get(<<"split_a">>, Vs),
    B = maps:get(<<"split_b">>, Vs),
    Dest = dest(A),
    {Port, _} = boot(jt808, <<"split_pair">>, Config),
    try
        S = connect(Port),
        ok = subscribe(Dest),
        ok = gen_tcp:send(S, inbound(A)),
        assert_no_deliver(jt808, <<"split_a_alone">>, Dest, 500),
        ok = gen_tcp:send(S, inbound(B)),
        assert_deliver(jt808, <<"split_pair">>, Dest, split_pair_payload(A, B)),
        %% Exactly one publish for the pair, not two.
        assert_no_deliver(jt808, <<"split_no_second">>, Dest, 500),
        gen_tcp:close(S)
    after
        stop_all()
    end.

%%%_* Boot / teardown -------------------------------------------------------

%% Boot a clean kernel + the protocol front end on an ephemeral port. Returns
%% {Port, DataDir}. The broker needs a running storage/router/queue/subscription
%% stack for the listener to publish into.
boot(Proto, Tag, Config) ->
    stop_all(),
    App = app_for(Proto),
    DataDir = filename:join([?config(priv_dir, Config),
                             atom_to_list(Proto) ++ "-" ++ binary_to_list(iolist_to_binary([Tag])),
                             "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    configure_kernel(DataDir),
    ok = application:set_env(App, enabled, true),
    ok = application:set_env(App, idle_timeout_ms, 1000),
    ok = application:set_env(App, listeners, []),
    apply_extra_env(Proto, Tag),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    %% Bring up the front end and its deps (ranch, ...) with no listeners, then
    %% start_listener stops just the front end and restarts it bound to a port.
    {ok, _} = application:ensure_all_started(App, temporary),
    Port = start_listener(Proto, App),
    {Port, DataDir}.

configure_kernel(DataDir) ->
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 1),
    ok = application:set_env(broker_router, partitions, 1),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_security, users, []),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, default_tenant, <<"t0">>),
    ok = application:set_env(broker_security, require_auth, []),
    ok.

%% Protocol-specific switches that make the front end answer uplinks, plus the
%% one vector whose wire semantics are config-explicit at the listener.
apply_extra_env(sl651, _) -> application:set_env(broker_proto_sl651, confirm_uplink, true);
apply_extra_env(hj212, _) -> application:set_env(broker_proto_hj212, respond_uplink, true);
apply_extra_env(jt809, <<"time_header_2019">>) ->
    application:set_env(broker_proto_jt809, version2019, true);
%% Reset explicitly: application env outlives a case, and a stale version2019
%% would make a later 2011 frame lose its first 8 body bytes to a bogus time
%% field (the 2019 header is config-explicit, the wire does not advertise it).
apply_extra_env(jt809, _) ->
    application:set_env(broker_proto_jt809, version2019, false);
apply_extra_env(_, _) -> ok.

start_listener(Proto, App) ->
    Port = free_port(),
    _ = application:stop(App),
    ok = application:set_env(App, listeners,
                             [#{port => Port, ref => {Proto, ct}}]),
    ok = application:start(App),
    Port.

stop_all() ->
    lists:foreach(fun(A) -> _ = application:stop(A) end,
                  [broker_proto_sl651, broker_proto_hj212, broker_proto_dlt376,
                   broker_proto_dlt645, broker_proto_jt808, broker_proto_jt1078,
                   broker_proto_jt809, broker_proto_jt905, broker_proto_jt32960,
                   broker_proto_jtactive,
                   broker_subscription, broker_event, broker_security,
                   broker_retain, broker_queue, broker_router, broker_storage]),
    ok.

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok;
                  {error, Other} -> exit({create_partition, P, Other})
              end
      end, broker_queue:partition_ids()).

free_port() ->
    {ok, L} = gen_tcp:listen(0, [{reuseaddr, true}]),
    {ok, P} = inet:port(L),
    ok = gen_tcp:close(L),
    P.

connect(Port) ->
    {ok, S} = gen_tcp:connect({127,0,0,1}, Port, [binary, {active, false}]),
    S.

recv(S) ->
    {ok, B} = gen_tcp:recv(S, 0, 3000),
    B.

subscribe(Dest) ->
    {ok, _} = broker_subscription:join(shared, Dest, <<"e2e-live">>, Dest, 0,
                                       <<"t0">>, #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"e2e-live">>, self(), false),
    ok.

%%%_* Assertions ------------------------------------------------------------

inbound(V) -> binary:decode_hex(iolist_to_binary(maps:get("inbound_hex", V))).

dest(V) -> iolist_to_binary(maps:get("destination", V)).

%% The exact body a subscriber must receive on the destination (hex string).
payload_hex(V) -> iolist_to_binary(maps:get("expected_payload_hex", V)).

%% JT/T 808 split pair: the published body is the piece bodies concatenated in
%% pkg_seq order (mirrors jt808_reassembly:finish/7). Neither piece's own vector
%% records a payload (has_pkg => true -> expected_payload_hex null); only the
%% reassembled pair publishes.
split_pair_payload(A, B) ->
    DA = maps:get("decoded", A),
    DB = maps:get("decoded", B),
    Pieces = lists:sort([{maps:get(pkg_seq, DA), maps:get(body, DA)},
                         {maps:get(pkg_seq, DB), maps:get(body, DB)}]),
    binary:encode_hex(iolist_to_binary([Body || {_, Body} <- Pieces])).

%% none | expected reply bytes
reply(V) ->
    case maps:get("outbound_reply_hex", V) of
        null -> none;
        Hex -> binary:decode_hex(iolist_to_binary(Hex))
    end.

assert_deliver(Proto, Tag, Dest, ExpectedHex0) ->
    Expected = binary:decode_hex(iolist_to_binary(ExpectedHex0)),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{destination = Dest,
                                                          payload = Pay}}} ->
            ?assertEqual({Proto, Tag, payload, Expected},
                         {Proto, Tag, payload, Pay})
    after 3000 -> ct:fail({Proto, Tag, no_delivery_on, Dest})
    end.

assert_no_deliver(Proto, Tag, Dest, TimeoutMs) ->
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{destination = Dest}}} ->
            ct:fail({Proto, Tag, unexpected_delivery_on, Dest})
    after TimeoutMs -> ok
    end.

assert_no_reply(Proto, Tag, S) ->
    ?assertEqual({Proto, Tag, no_reply, {error, timeout}},
                 {Proto, Tag, no_reply, gen_tcp:recv(S, 0, 600)}).