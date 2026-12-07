%% @doc S13 third-party conformance scaffold: pin the SERVER-side wire contract
%% for the industry-protocol front-ends as golden vectors.
%%
%% Why this exists. S13 ships ten front-ends (SL651, HJ 212, DL/T 376, DL/T 645,
%% JT/T 808, JT/T 1078, and the P6-P9 additions JT/T 809, JT/T 905, GB/T 32960 /
%% JTNewEnergy, and the JTActiveSafety attachment layout). None of them has
%% independent third-party client evidence -- no real external Java/Go/C#
%% reference terminal or SDK session has been run against them. That gap is
%% declared honestly in the ADRs and reports; it is not closed here, because
%% closing it requires an external client this environment does not have.
%%
%% The P6-P9 four were pinned the same way and are ingest-only (no platform
%% reply). Their only third-party cross-check is against the same C# libraries
%% (SmallChi) our codecs were modelled on, so it is NOT independent-implementation
%% evidence either.
%%
%% What this harness does instead: it captures the contract a conformant client
%% MUST interoperate with, produced entirely from the shipped codecs -- the same
%% code the listeners run. For each protocol it records several representative
%% vectors (taken verbatim from that protocol's codec_SUITE), and for each:
%%
%%   * inbound_hex  -- the exact wire bytes the front-end accepts;
%%   * decoded      -- the parse map it extracts from them;
%%   * round_trip_ok/reencoded_hex -- re-encoding the parse map and whether it
%%                     reproduces the sample byte-for-byte;
%%   * outbound_reply_hex -- the exact auto-reply bytes where the codec emits
%%                     one (SL651 ETX->EOT, HJ 212 A-bit->CN=9014); otherwise
%%                     null, with a reply_note if a reply exists but is
%%                     conn-level rather than codec-level;
%%   * destination  -- the topic the front-end routes the decoded frame to;
%%   * expected_payload_hex -- the exact body a subscriber receives on that
%%                     destination: the field the *_publish module copies into
%%                     #broker_message.payload, projected from `decoded'. This is
%%                     a server-side (subscriber-facing) contract, NOT something
%%                     the terminal sees on the wire -- the terminal only observes
%%                     inbound_hex -> outbound_reply_hex. It is null for vectors
%%                     that do not publish on their own (an incomplete M3
%%                     fragment, an unpaired JT/T 808 split piece).
%%
%% These golden vectors are the agreement point: a Java/Go client is conformant
%% iff it produces these inbound bytes and interprets these outbound bytes the
%% same way. golden_vectors.json is what you hand an implementer; the checklist
%% in README.md is what you fill in once a real client runs.
%%
%% The CT freshness guard (s13_conformance_golden_SUITE) imports vectors/0 and
%% vectors_json/0 to re-derive these vectors and diff them against the committed
%% results/golden_vectors.json, so codec drift fails CI. The module itself boots
%% nothing, binds nothing -- it is a pure codec-level helper, not a suite.
-module(conformance_golden).

-export([main/0, run/1, vectors/0, vectors_json/0]).

main() ->
    run(#{out_dir => out_dir()}),
    init:stop().

out_dir() ->
    case os:getenv("CONF_RESULTS") of
        false -> filename:join(beam_dir(), "results");
        "" -> filename:join(beam_dir(), "results");
        P -> P
    end.

beam_dir() ->
    case code:which(?MODULE) of
        Path when is_list(Path) -> filename:dirname(Path);
        _ -> "."
    end.

run(Opts) ->
    OutDir = maps:get(out_dir, Opts),
    ok = filelib:ensure_dir(filename:join(OutDir, "x")),
    Protocols = [sl651(), hj212(), dlt376(), dlt645(), jt808(), jt1078(),
                 jt809(), jt905(), jt32960(), jtactive()],
    Vectors = vectors(Protocols),
    File = filename:join(OutDir, "golden_vectors.json"),
    ok = file:write_file(File, json(vectors_doc(Vectors))),
    io:format("[conf] wrote ~s~n", [File]),
    maps:foreach(
      fun(Proto, Variants) ->
              maps:foreach(
                fun(VName, V) ->
                        io:format("[conf] ~s/~s: decode=~p roundtrip=~p reply=~p dest=~s~n",
                                  [Proto, VName,
                                   maps:get("decode_ok", V),
                                   maps:get("round_trip_ok", V),
                                   (maps:get("outbound_reply_hex", V) =/= null),
                                   maps:get("destination", V)])
                end, Variants)
      end, Vectors).

%% Protocols -> #{Protocol => #{Variant => Vector}}
vectors(Protocols) ->
    maps:from_list(
      [{Proto, maps:from_list([{VN, vector(Proto, VN, Spec)}
                               || {VN, Spec} <- VarList])}
       || {Proto, VarList} <- Protocols]).

%% The full vector set, for the CT freshness guard to re-derive and diff
%% against the committed results/golden_vectors.json.
vectors() ->
    vectors([sl651(), hj212(), dlt376(), dlt645(), jt808(), jt1078(),
             jt809(), jt905(), jt32960(), jtactive()]).

%% The exact bytes run/1 writes to golden_vectors.json, so the CT freshness
%% guard can diff the committed artifact against a freshly generated copy in
%% memory -- no scratch file, no disk side effects.
vectors_json() ->
    iolist_to_binary(json(vectors_doc(vectors()))).

vector(Proto, VName, Spec) ->
    Sample = maps:get(sample, Spec),
    Source = maps:get(source, Spec),
    Decode = maps:get(decode, Spec),
    Reencode = maps:get(reencode, Spec),
    Dest = maps:get(destination, Spec),
    Reply = maps:get(reply, Spec),
    Decoded = Decode(Sample),
    Reencoded = Reencode(Decoded),
    #{"variant" => VName,
      "sample_source" => Source,
      "inbound_hex" => hex(Sample),
      "decode_ok" => decode_ok(Decoded),
      "decoded" => decoded_json(Decoded),
      "round_trip_ok" => round_trip(Sample, Reencoded),
      "reencoded_hex" => hex(Reencoded),
      "destination" => Dest(Decoded),
      "expected_payload_hex" => payload_hex(Proto, VName, Decoded),
      "outbound_reply_hex" => reply_hex(Reply(Decoded)),
      "reply_note" => maps:get(reply_note, Spec, null)}.

%% The published payload is a pure projection of `decoded': exactly the field
%% the matching *_publish module copies into #broker_message.payload (see
%% sl651_publish: payload = body; hj212_publish: segment; dlt376_publish:
%% user_data; dlt645_publish: data; jt808_publish: body; jt1078_publish: body;
%% jt809/jt905/jt32960/jtactive_publish: body).
%%
%% It is null where no message is published for this vector alone: an M3
%% fragment (reassembly incomplete) and an individual JT/T 808 split piece
%% (only the reassembled pair publishes, which the e2e suite checks directly).
payload_hex(sl651, <<"m3_packet_reassembly">>, _) -> null;
payload_hex(sl651, _VName, {ok, F}) -> hex(maps:get(body, F));
payload_hex(hj212, _VName, {ok, P}) -> hex(maps:get(segment, P));
payload_hex(dlt376, _VName, {ok, P}) -> hex(maps:get(user_data, P));
payload_hex(dlt645, _VName, {ok, P}) -> hex(maps:get(data, P));
payload_hex(jt808, _VName, {ok, P}) ->
    case maps:get(has_pkg, P, false) of
        true -> null;                       %% split piece: wait for the pair
        false -> hex(maps:get(body, P))
    end;
payload_hex(jt1078, _VName, {ok, P}) -> hex(maps:get(body, P, <<>>));
payload_hex(jt809, _VName, {ok, P}) -> hex(maps:get(body, P));
payload_hex(jt905, _VName, {ok, P}) -> hex(maps:get(body, P));
payload_hex(jt32960, _VName, {ok, P}) -> hex(maps:get(body, P));
payload_hex(jtactive, _VName, {ok, P}) -> hex(maps:get(body, P));
payload_hex(_Proto, _VName, _Decoded) -> null.

%%%_* Protocols (each returns {Name, [VariantName => Spec]}) -----------------

sl651() ->
    {sl651,
     [{<<"timing_etx">>,
       #{sample =>
         <<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,
           16#00,16#00,16#32,16#00,16#03,16#02,
           16#01,16#02,16#03,16#03,16#2c,16#7a>>,
         source => <<"sl651_codec_SUITE ?TIMING">>,
         decode => fun sl651_decode/1, reencode => fun sl651_reencode/1,
         destination => fun sl651_dest/1,
         reply => fun({ok, F}) -> sl651_codec:confirm(F, eot); (_) -> <<>> end}},
      {<<"m3_packet_reassembly">>,
       #{sample =>
         <<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,
           16#00,16#00,16#32,16#00,16#03,16#16,
           16#00,16#20,16#01,16#01,16#02,16#03,16#17,16#e2,16#b2>>,
         source => <<"sl651_codec_SUITE ?M3">>,
         decode => fun sl651_decode/1, reencode => fun sl651_reencode/1,
         destination => fun sl651_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"M3 reassembly reply (EOT ack / NAK for missing packets) "
                         "is built in sl651_conn, not the codec">>}},
      {<<"ascii_etx">>,
       #{sample =>
         <<16#01, "01", "3031323334", "0000", "32", "0003", "02",
           "010203", "03", "57B1">>,
         source => <<"sl651_codec_SUITE ?ASCII">>,
         decode => fun sl651_decode/1, reencode => fun sl651_reencode/1,
         destination => fun sl651_dest/1,
         reply => fun({ok, F}) -> sl651_codec:confirm(F, eot); (_) -> <<>> end}}]}.

hj212() ->
    {hj212,
     [{<<"upload_cn2011_flag5">>,
       #{sample =>
         <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
           "MN=010000A8900016F000169DC0;Flag=5;CP=&&DataTime=20240101123045;"
           "a21001-Rtd=25.40,a21001-Flag=N&&E981\r\n">>,
         source => <<"hj212_codec_SUITE ?UPLOAD">>,
         decode => fun hj212_decode/1, reencode => fun hj212_reencode/1,
         destination => fun hj212_dest/1,
         reply => fun hj212_reply/1}},
      {<<"noack_cn2011_flag4">>,
       #{sample =>
         <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
           "MN=010000A8900016F000169DC0;Flag=4;CP=&&DataTime=20240101123045;"
           "a21001-Rtd=25.40,a21001-Flag=N&&EA41\r\n">>,
         source => <<"hj212_codec_SUITE ?NOACK">>,
         decode => fun hj212_decode/1, reencode => fun hj212_reencode/1,
         destination => fun hj212_dest/1,
         reply => fun hj212_reply/1,
         reply_note => <<"Flag=4 has the A bit clear, so no CN=9014 answer">>}},
      {<<"multi_cn2051_flag6">>,
       #{sample =>
         <<"##0154QN=20240101123045123;ST=32;CN=2051;PW=123456;"
           "MN=010000A8900016F000169DC0;Flag=6;PNUM=2;PNO=1;"
           "CP=&&DataTime=20240101123000;a21001-Avg=25.40,a21001-Flag=N&&0D80\r\n">>,
         source => <<"hj212_codec_SUITE ?MULTI">>,
         decode => fun hj212_decode/1, reencode => fun hj212_reencode/1,
         destination => fun hj212_dest/1,
         reply => fun hj212_reply/1,
         reply_note => <<"Flag=6 (A bit clear) + CN=2051: no CN=9014 answer">>}}]}.

dlt376() ->
    {dlt376,
     [{<<"synth_l8">>,
       #{sample =>
         <<16#68,16#28,16#00,16#28,16#00,16#68,16#41,
           16#12,16#34,16#56,16#78,16#9A,16#01,16#02,16#03,16#04,
           16#F9,16#16>>,
         source => <<"dlt376_codec_SUITE ?SYNTH_A (8-bit length)">>,
         decode => fun dlt376_decode/1, reencode => fun dlt376_reencode/1,
         destination => fun dlt376_dest/1,
         reply => fun(_) -> <<>> end}},
      {<<"synth_l16">>,
       #{sample =>
         <<16#68,16#2A,16#00,16#2A,16#00,16#68,16#41,
           16#12,16#34,16#56,16#78,16#9A,16#01,16#02,16#03,16#04,
           16#F9,16#16>>,
         source => <<"dlt376_codec_SUITE ?SYNTH_B (L16 length mode)">>,
         decode => fun dlt376_decode/1, reencode => fun dlt376_reencode/1,
         destination => fun dlt376_dest/1,
         reply => fun(_) -> <<>> end}}]}.

dlt645() ->
    {dlt645,
     [{<<"read_data">>,
       #{sample =>
         <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#11,16#04,
           16#33,16#33,16#33,16#33,16#E7,16#16>>,
         source => <<"dlt645_codec_SUITE ?READ_DATA (ctrl 0x11)">>,
         decode => fun dlt645_decode/1, reencode => fun dlt645_reencode/1,
         destination => fun dlt645_dest/1,
         reply => fun(_) -> <<>> end}},
      {<<"read_addr">>,
       #{sample =>
         <<16#68,16#06,16#05,16#04,16#03,16#02,16#01,16#68,16#13,16#00,
           16#F8,16#16>>,
         source => <<"dlt645_codec_SUITE ?READ_ADDR (ctrl 0x13, empty data)">>,
         decode => fun dlt645_decode/1, reencode => fun dlt645_reencode/1,
         destination => fun dlt645_dest/1,
         reply => fun(_) -> <<>> end}},
      {<<"read_response">>,
       #{sample =>
         <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#91,16#08,
           16#33,16#33,16#33,16#33,16#AB,16#89,16#67,16#45,16#4B,16#16>>,
         source => <<"dlt645_codec_SUITE ?RESPONSE (ctrl 0x91, data present)">>,
         decode => fun dlt645_decode/1, reencode => fun dlt645_reencode/1,
         destination => fun dlt645_dest/1,
         reply => fun(_) -> <<>> end}}]}.

jt808() ->
    {jt808,
     [{<<"loc_2013">>,
       #{sample =>
         <<16#7E,16#02,16#00,16#00,16#0E,16#01,16#39,16#12,16#34,16#56,16#78,
           16#00,16#01,
           0,0,0,0,0,0,0,0,0,0,0,0,0,0,
           16#3D,16#7E>>,
         source => <<"jt808_codec_SUITE ?LOC2013 (msg 0x0200, 2013)">>,
         decode => fun jt808_decode/1, reencode => fun jt808_reencode/1,
         destination => fun jt808_dest/1,
         reply => fun(_) -> <<>> end}},
      {<<"loc_2019">>,
       #{sample =>
         <<16#7E,16#02,16#00,16#40,16#0E,16#01,
           16#08,16#60,16#12,16#34,16#56,16#78,16#90,16#12,16#34,16#56,
           16#00,16#01,
           0,0,0,0,0,0,0,0,0,0,0,0,0,0,
           16#CC,16#7E>>,
         source => <<"jt808_codec_SUITE ?LOC2019 (2019, version marker)">>,
         decode => fun jt808_decode/1, reencode => fun jt808_reencode/1,
         destination => fun jt808_dest/1,
         reply => fun(_) -> <<>> end}},
      {<<"split_a">>,
       #{sample =>
         <<16#7E,16#02,16#00,16#20,16#07,16#01,16#39,16#12,16#34,16#56,16#78,
           16#00,16#01,16#00,16#02,16#00,16#01,
           0,0,0,0,0,0,0,16#17,16#7E>>,
         source => <<"jt808_codec_SUITE ?SPLIT_A (subpackage 1/2)">>,
         decode => fun jt808_decode/1, reencode => fun jt808_reencode/1,
         destination => fun jt808_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"platform ack (0x8100) is out of scope; "
                         "split pieces are reassembled in jt808_conn">>}},
      {<<"split_b">>,
       #{sample =>
         <<16#7E,16#02,16#00,16#20,16#07,16#01,16#39,16#12,16#34,16#56,16#78,
           16#00,16#01,16#00,16#02,16#00,16#02,
           0,0,0,0,0,0,0,16#14,16#7E>>,
         source => <<"jt808_codec_SUITE ?SPLIT_B (subpackage 2/2)">>,
         decode => fun jt808_decode/1, reencode => fun jt808_reencode/1,
         destination => fun jt808_dest/1,
         reply => fun(_) -> <<>> end}}]}.

jt1078() ->
    {jt1078,
     [{<<"video_p">>,
       #{sample => h(<<"3031636481E20001011234567810011000000000000003E8028000280005000001AABB">>),
         source => <<"jt1078_codec_SUITE ?VIDEO_P (video P-frame)">>,
         decode => fun jt1078_decode/1, reencode => fun(_) -> <<>> end,
         destination => fun({ok, P}) -> jt1078_publish:destination(blob(P)); (_) -> null end,
         reply => fun(_) -> <<>> end,
         reply_note => <<"JT/T 1078 is ingest-only; media body is opaque so no 1:1 reencode">>}},
      {<<"audio">>,
       #{sample => h(<<"303163648186000501123456781001300000000000000BB8000401020304">>),
         source => <<"jt1078_codec_SUITE ?AUDIO">>,
         decode => fun jt1078_decode/1, reencode => fun(_) -> <<>> end,
         destination => fun({ok, P}) -> jt1078_publish:destination(blob(P)); (_) -> null end,
         reply => fun(_) -> <<>> end}},
      {<<"transparent">>,
       #{sample => h(<<"303163648180000601123456781001400003090909">>),
         source => <<"jt1078_codec_SUITE ?TRANSPARENT">>,
         decode => fun jt1078_decode/1, reencode => fun(_) -> <<>> end,
         destination => fun({ok, P}) -> jt1078_publish:destination(blob(P)); (_) -> null end,
         reply => fun(_) -> <<>> end}}]}.

%% JT/T 809 (P6): ingest-only platform-to-platform. The 72-byte login is the
%% C# reference `JT809_0x1001PackageTest' vector; the 34-byte 2019 frame pins
%% the 8-byte time field (config-explicit, since the wire does not advertise the
%% revision). Both re-encode byte-for-byte through jt809_codec:encode/1.
jt809() ->
    {jt809,
     [{<<"login_2011">>,
       #{sample =>
         h(<<"5B000000480000008510010133EFB8010000000000270F"
             "0133EFB832303138303932303132372E302E302E31"
             "00000000000000000000000000000000000000000000000329"
             "6A915D">>),
         source => <<"jt809_codec_SUITE ?login2011 (C# reference 0x1001, 72-byte frame)">>,
         decode => fun jt809_decode/1, reencode => fun jt809_reencode/1,
         destination => fun jt809_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"JT/T 809 is ingest-only; the 0x1001/0x1002 login "
                         "handshake is platform business (ADR-045)">>}},
      {<<"time_header_2019">>,
       #{sample =>
         h(<<"5B00000022000000071005010203040100000000000000"
             "202401011200000017045D">>),
         source => <<"jt809_codec_SUITE ?decodes_2019_time_header (8-byte time, version2019)">>,
         decode => fun jt809_decode_2019/1, reencode => fun jt809_reencode/1,
         destination => fun jt809_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"the 2019 header is config-explicit: the wire does not "
                         "advertise the revision, so version2019 => true is required">>}}]}.

%% JT/T 905 (P7): ingest-only. 6-byte BCD ISU, 7E-delimited, XOR checksum.
%% `location_0200` re-encodes byte-for-byte; `escaping_0700` pins the 7D/7E
%% escaping on a body that contains both delimiters.
jt905() ->
    {jt905,
     [{<<"location_0200">>,
       #{sample =>
         h(<<"7E020000271122334455660001"
             "000000010000000200BA7F0E07E4F11C003C00"
             "2110152110100104000004B00202006F0302006F"
             "1C7E">>),
         source => <<"jt905_codec_SUITE ?location (C# reference 0x0200, 43-byte frame)">>,
         decode => fun jt905_decode/1, reencode => fun jt905_reencode/1,
         destination => fun jt905_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"JT/T 905 is ingest-only (ADR-046)">>}},
      {<<"escaping_0700">>,
       #{sample => h(<<"7E0700000511223344556600097D027D01007D027D017C7E">>),
         source => <<"jt905_codec_SUITE ?encode_roundtrips_with_escaping (0x0700)">>,
         decode => fun jt905_decode/1, reencode => fun jt905_reencode/1,
         destination => fun jt905_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"body contains 7E/7D, so the whole frame is escaped">>}}]}.

%% GB/T 32960 (P8): `##` magic, 17-byte VIN, BCC over [2..len-2]. Both the
%% 25-byte zero-body heartbeat (0x07) and the 67-byte login (0x01, 42-byte data
%% unit) re-encode byte-for-byte.
jt32960() ->
    {jt32960,
     [{<<"heartbeat_07">>,
       #{sample => h(<<"232307FE3132333435363738390000000000000000010000C9">>),
         source => <<"jt32960_codec_SUITE ?heartbeat (C# reference 0x07, 25-byte frame)">>,
         decode => fun jt32960_decode/1, reencode => fun jt32960_reencode/1,
         destination => fun jt32960_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"GB/T 32960 is ingest-only (ADR-047); only "
                         "EncryptMethod=0x01 is landed">>}},
      {<<"login_01">>,
       #{sample =>
         h(<<"232301FE313233343536373839000000000000000001002A"
             "130116173738000131323334353637383939383736353433323130300304"
             "313233343435363739383730FD">>),
         source => <<"jt32960_codec_SUITE ?login (0x01, 42-byte data unit)">>,
         decode => fun jt32960_decode/1, reencode => fun jt32960_reencode/1,
         destination => fun jt32960_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"VIN is NUL-padded on the wire; destination uses the trimmed VIN">>}}]}.

%% JTActiveSafety attachment (P9): `30 31 63 64` + 50-byte NUL-padded file name
%% + offset(4 BE) + length(4 BE) + body. `attachment_alarm_xlsx` is the C#
%% reference vector; `attachment_empty_bin` pins a zero-length chunk (62-byte
%% frame) so the header-only boundary is covered.
jtactive() ->
    {jtactive,
     [{<<"attachment_alarm_xlsx">>,
       #{sample =>
         h(<<"30316364616C61726D2E786C737800000000000000000000000000000000000000"
             "00000000000000000000000000000000000000000000000001000000050102030405">>),
         source => <<"jtactive_codec_SUITE ?reference (C# reference, 67-byte frame)">>,
         decode => fun jtactive_decode/1, reencode => fun jtactive_reencode/1,
         destination => fun jtactive_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"JTActiveSafety attachment is ingest-only; offset/length "
                         "ride in proto_meta for consumer reassembly (ADR-048)">>}},
      {<<"attachment_empty_bin">>,
       #{sample =>
         h(<<"30316364656D7074792E62696E"
             "00000000000000000000000000000000000000000000"
             "00000000000000000000000000000000000000"
             "00000000" "00000000">>),
         source => <<"jtactive_codec_SUITE ?zero_length_body_roundtrip (62-byte frame)">>,
         decode => fun jtactive_decode/1, reencode => fun jtactive_reencode/1,
         destination => fun jtactive_dest/1,
         reply => fun(_) -> <<>> end,
         reply_note => <<"zero-length chunk: header only, no body">>}}]}.

%% jt1078_publish:destination/1 keys off sim_hex; the conn derives it from the
%% raw sim bytes. Mirror that so the recorded destination is the real one.
blob(P) when is_map(P) ->
    P#{sim_hex => binary:encode_hex(maps:get(sim, P, <<>>))};
blob(_) -> #{}.

h(HexBin) -> binary:decode_hex(HexBin).

%%%_* Decode / reencode / destination per protocol --------------------------

sl651_decode(S) -> decode3(sl651_codec, S).
sl651_reencode({ok, F}) -> sl651_codec:encode(F); sl651_reencode(_) -> <<>>.
sl651_dest({ok, F}) -> sl651_publish:destination(F); sl651_dest(_) -> null.

hj212_decode(S) -> decode3(hj212_codec, S).
hj212_reencode({ok, P}) -> hj212_codec:encode(P); hj212_reencode(_) -> <<>>.
hj212_dest({ok, P}) -> hj212_publish:destination(P); hj212_dest(_) -> null.
hj212_reply({ok, P}) ->
    case hj212_codec:response(P) of
        {ok, Bin} -> Bin;
        ignore -> <<>>
    end;
hj212_reply(_) -> <<>>.

dlt376_decode(S) -> decode3(dlt376_codec, S).
dlt376_reencode({ok, P}) -> dlt376_codec:encode(P); dlt376_reencode(_) -> <<>>.
dlt376_dest({ok, P}) -> dlt376_publish:destination(P); dlt376_dest(_) -> null.

dlt645_decode(S) -> decode3(dlt645_codec, S).
dlt645_reencode({ok, P}) -> dlt645_codec:encode(P); dlt645_reencode(_) -> <<>>.
dlt645_dest({ok, P}) -> dlt645_publish:destination(P); dlt645_dest(_) -> null.

jt808_decode(S) -> decode3(jt808_codec, S).
jt808_reencode({ok, P}) -> jt808_codec:encode(P); jt808_reencode(_) -> <<>>.
jt808_dest({ok, P}) -> jt808_publish:destination(P); jt808_dest(_) -> null.

jt1078_decode(S) -> decode3(jt1078_codec, S).

jt809_decode(S) -> decode3(jt809_codec, S).

%% The 2019 header is config-explicit at the listener (version2019 => true), so
%% the golden vector carries its own decode fun rather than relying on the
%% default (2011) arity-1 path.
jt809_decode_2019(S) ->
    case jt809_codec:decode(S, true) of
        {ok, P, <<>>} -> {ok, P};
        Other -> Other
    end.

jt809_reencode({ok, P}) -> jt809_codec:encode(P); jt809_reencode(_) -> <<>>.
jt809_dest({ok, P}) -> jt809_publish:destination(P); jt809_dest(_) -> null.

jt905_decode(S) -> decode3(jt905_codec, S).
jt905_reencode({ok, P}) -> jt905_codec:encode(P); jt905_reencode(_) -> <<>>.
jt905_dest({ok, P}) -> jt905_publish:destination(P); jt905_dest(_) -> null.

jt32960_decode(S) -> decode3(jt32960_codec, S).
jt32960_reencode({ok, P}) -> jt32960_codec:encode(P); jt32960_reencode(_) -> <<>>.
jt32960_dest({ok, P}) -> jt32960_publish:destination(P); jt32960_dest(_) -> null.

jtactive_decode(S) -> decode3(jtactive_codec, S).
jtactive_reencode({ok, P}) -> jtactive_codec:encode(P); jtactive_reencode(_) -> <<>>.
jtactive_dest({ok, P}) -> jtactive_publish:destination(P); jtactive_dest(_) -> null.

decode3(Mod, S) ->
    case Mod:decode(S) of
        {ok, P, <<>>} -> {ok, P};
        Other -> Other
    end.

%%%_* Result shaping -------------------------------------------------------

decode_ok({ok, _}) -> true;
decode_ok(_) -> false.

decoded_json({ok, P}) -> P;
decoded_json(Other) -> Other.

round_trip(Sample, Reencoded) -> Sample =:= Reencoded.

reply_hex(<<>>) -> null;
reply_hex(Bin) when is_binary(Bin) -> hex(Bin);
reply_hex(_) -> null.

hex(Bin) when is_binary(Bin) ->
    string:uppercase(binary:encode_hex(Bin));
hex(_) -> null.

%%%_* JSON ----------------------------------------------------------------

vectors_doc(Vectors) ->
    #{"generated_at" => iso8601(),
      "otp_release" => list_to_binary(erlang:system_info(otp_release)),
      "note" => <<"server-side wire contract from the shipped codecs; "
                  "NO third-party client has run against these front-ends">>,
      "vectors" => Vectors}.

json(M) when is_map(M) ->
    Pairs = [["  ", quote(K), ": ", json(V)]
             || {K, V} <- lists:sort(maps:to_list(M))],
    [$\{, $\n, join(Pairs, ",\n"), $\n, $\}];
json(L) when is_list(L) ->
    [$\[, join([json(E) || E <- L], ", "), $\]];
json(T) when is_tuple(T) ->
    json(tuple_to_list(T));
json(B) when is_binary(B) -> quote(B);
json(null) -> "null";
json(true) -> "true";
json(false) -> "false";
json(N) when is_integer(N) -> integer_to_list(N);
json(F) when is_float(F) -> float_to_list(F, [{decimals, 3}]);
json(A) when is_atom(A) -> quote(atom_to_binary(A, utf8)).

quote(S) ->
    Bin = to_binary(S),
    Esc = << <<(escape(C))/binary>> || <<C>> <= Bin >>,
    [$\", Esc, $\"].

to_binary(B) when is_binary(B) -> B;
to_binary(L) when is_list(L) -> list_to_binary(L);
to_binary(A) when is_atom(A) -> atom_to_binary(A, utf8).

escape(C) when C =:= $\" -> <<"\\\"">>;
escape(C) when C =:= $\\ -> <<"\\\\">>;
escape(C) when C >= 16#20, C =< 16#7E -> <<C>>;
escape(C) -> hexbyte(C).

%% Non-printable byte as `\u00NN`: valid JSON, lossless (each escape is one byte).
hexbyte(C) -> <<$\\, $u, $0, $0, (hexdigit(C bsr 4)), (hexdigit(C band 16#F))>>.

hexdigit(N) when N < 10 -> $0 + N;
hexdigit(N) when N < 16 -> $A + N - 10.

join([], _Sep) -> "";
join([X], _Sep) -> X;
join([X | Xs], Sep) -> [X, Sep, join(Xs, Sep)].

iso8601() ->
    {{Y, Mo, D}, {H, Mi, Sc}} = calendar:universal_time(),
    unicode:characters_to_binary(
      io_lib:format("~4..0w-~2..0w-~2..0wT~2..0w:~2..0w:~2..0wZ",
                    [Y, Mo, D, H, Mi, Sc])).