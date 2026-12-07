%% @doc HJ 212-2017 pollution-source online monitoring frame codec.
%%
%% Pure functions, no process and no IO.
%%
%% Wire layout (reference `ProtocolGenerator'/`ProtocolParser' and the standard
%% §6.3):
%%   "##" | data-length 4 ASCII decimal | data segment | CRC 4 hex | CR LF
%% The data segment is
%%   QN=..;ST=..;CN=..;PW=..;MN=..;Flag=..;[PNUM=..;PNO=..;]CP=&&..&&
%% The data area uses `key=value', `;' between projects, `,' between values of
%% the same project, wrapped in `&&'.
%%
%% CRC16/IBM per HJ 212-2017 Appendix A: init 0xFFFF, poly 0xA001, the byte is
%% XORed into the register's HIGH byte before the 8 shifts; written as four
%% uppercase hex digits (the full 16-bit register, zero padded). See `crc16/1'.
-module(hj212_codec).

-export([crc16/1, frame_size/1, decode/1, encode/1, parse_segment/1,
         response/1]).

-type packet() :: #{header := binary(), length := non_neg_integer(),
                    segment := binary(), crc := non_neg_integer(),
                    footer := binary(), qn := binary() | undefined,
                    st := binary() | undefined, cn := binary() | undefined,
                    pw := binary() | undefined, mn := binary() | undefined,
                    flag := non_neg_integer() | undefined,
                    flags := map(), pnum := binary() | undefined,
                    pno := binary() | undefined,
                    fields := [{binary(), binary()}],
                    cp := [{binary(), binary()}], cp_raw := binary(),
                    data_time := binary() | undefined}.
-export_type([packet/0]).

-define(HEADER, <<"##">>).
-define(FOOTER, <<"\r\n">>).
-define(MAX_LEN, 9999).
-define(RESPONSE_CN, <<"9014">>).

%%%_* CRC -------------------------------------------------------------------

-spec crc16(binary()) -> non_neg_integer().
%% CRC16/IBM as specified by HJ 212-2017 Appendix A: init 0xFFFF, poly 0xA001,
%% and the incoming byte is XORed into the HIGH byte of the register
%% (step 3 of the standard: `crc_reg = (crc_reg >> 8) ^ byte'), NOT the low byte
%% as canonical Modbus does. This is verified against the standard's own worked
%% example (`...CP=&&RtdInterval=30&&1C80') and three independent third-party
%% implementations (see test/protocol-compatibility/s13/thirdparty/hj212-go).
crc16(Bin) -> crc16(Bin, 16#FFFF).

crc16(<<>>, Crc) -> Crc;
crc16(<<B, Rest/binary>>, Crc0) -> crc16(Rest, crc_bits((Crc0 bsr 8) bxor B, 8)).

crc_bits(Crc, 0) -> Crc;
crc_bits(Crc, N) when Crc band 1 =:= 1 ->
    crc_bits((Crc bsr 1) bxor 16#A001, N - 1);
crc_bits(Crc, N) ->
    crc_bits(Crc bsr 1, N - 1).

%%%_* Framing ---------------------------------------------------------------

%% @doc Whole-frame size from the header (`Total = 12 + DataLen'). `more' means
%% the header itself is still incomplete; anything else is a malformed
%% candidate.
-spec frame_size(binary()) -> {ok, pos_integer()} | more | {error, term()}.
frame_size(<<>>) -> more;
frame_size(<<"#">>) -> more;
frame_size(<<"##">>) -> more;
frame_size(<<"##", LenBin:4/binary, _/binary>>) ->
    case decimal(LenBin) of
        {ok, Len} when Len =< ?MAX_LEN -> {ok, 12 + Len};
        _ -> {error, bad_length}
    end;
frame_size(<<"##", _/binary>>) -> more;
frame_size(_) -> {error, bad_header}.

-spec decode(binary()) -> {ok, packet(), binary()} | more | {error, term()}.
decode(Buffer) ->
    case frame_size(Buffer) of
        {ok, Total} when byte_size(Buffer) >= Total ->
            <<Frame:Total/binary, Rest/binary>> = Buffer,
            case decode_frame(Frame) of
                {ok, P} -> {ok, P, Rest};
                {error, _} = E -> E
            end;
        {ok, _Total} -> more;
        Other -> Other
    end.

decode_frame(<<"##", LenBin:4/binary, Rest/binary>>) ->
    Len = binary_to_integer(LenBin),
    case Rest of
        <<Segment:Len/binary, CrcBin:4/binary, Footer:2/binary>> ->
            case {Footer, hex(CrcBin), crc16(Segment)} of
                {?FOOTER, {ok, Crc}, Crc} ->
                    {ok, (parse_segment(Segment))#{header => ?HEADER,
                                                   length => Len,
                                                   crc => Crc,
                                                   footer => ?FOOTER}};
                {?FOOTER, _, _} ->
                    {error, bad_crc};
                _ ->
                    {error, bad_footer}
            end;
        _ ->
            {error, bad_footer}
    end.

%% @doc Rebuild a frame from `#{segment := binary()}'. Length and CRC are always
%% recomputed, so a decoded packet round-trips byte for byte.
-spec encode(map()) -> binary().
encode(#{segment := Segment}) ->
    Len = byte_size(Segment),
    Len =< ?MAX_LEN orelse erlang:error(segment_too_long),
    <<?HEADER/binary, (pad4(Len))/binary, Segment/binary,
      (hex4(crc16(Segment)))/binary, ?FOOTER/binary>>.

%%%_* Segment parsing -------------------------------------------------------

%% @doc Parse the data segment into an outer field list plus the `CP' data area.
%% Order and duplicate keys are preserved in `fields'/`cp'.
-spec parse_segment(binary()) -> map().
parse_segment(Segment) ->
    {Before, Inner, After} = split_cp(Segment),
    Outer = kv_pairs(Before, <<";">>, false) ++
            kv_pairs(After, <<";">>, false),
    Cp = kv_pairs(Inner, <<";">>, true),
    Get = fun(K) -> first(K, Outer) end,
    Flag = int(Get(<<"Flag">>)),
    #{segment => Segment, header => ?HEADER, footer => ?FOOTER,
      qn => Get(<<"QN">>), st => Get(<<"ST">>), cn => Get(<<"CN">>),
      pw => Get(<<"PW">>), mn => Get(<<"MN">>), flag => Flag,
      flags => flag_bits(Flag), pnum => Get(<<"PNUM">>),
      pno => Get(<<"PNO">>), fields => Outer, cp => Cp, cp_raw => Inner,
      data_time => first(<<"DataTime">>, Cp)}.

split_cp(Segment) ->
    case binary:split(Segment, <<"CP=&&">>) of
        [_NoCp] -> {Segment, <<>>, <<>>};
        [Before, Rest] ->
            case binary:split(Rest, <<"&&">>) of
                [Inner, After] -> {Before, Inner, After};
                [Inner] -> {Before, Inner, <<>>}
            end
    end.

kv_pairs(<<>>, _Sep, _Expand) -> [];
kv_pairs(Bin, Sep, Expand) ->
    lists:flatmap(fun(Piece) -> expand(Piece, Expand) end,
                  binary:split(Bin, Sep, [global])).

expand(<<>>, _Expand) -> [];
expand(Piece, false) -> one_pair(Piece);
expand(Piece, true) ->
    lists:flatmap(fun one_pair/1,
                  binary:split(Piece, <<",">>, [global])).

one_pair(Piece) ->
    case binary:split(Piece, <<"=">>) of
        [Key, Value] -> [{trim(Key), trim(Value)}];
        _ -> []
    end.

first(_Key, []) -> undefined;
first(Key, [{Key, Value} | _]) -> Value;
first(Key, [_ | Rest]) -> first(Key, Rest).

flag_bits(undefined) ->
    #{a => false, d => false, v0 => false, version => undefined};
flag_bits(Flag) when is_integer(Flag) ->
    #{a => (Flag band 1) =/= 0,
      d => (Flag band 2) =/= 0,
      v0 => (Flag band 4) =/= 0,
      version => case Flag band 4 of
                     0 -> 2005;
                     _ -> 2017
                 end}.

int(undefined) -> undefined;
int(Bin) ->
    try {ok, binary_to_integer(Bin)} of
        {ok, N} -> N
    catch
        _:_ -> undefined
    end.

%%%_* Response --------------------------------------------------------------

%% @doc Build the `CN=9014' data answer for a frame whose Flag has the A bit
%% (1). The answer echoes QN/ST/PW/MN and carries `Flag=4;CP=&&&&', matching the
%% reference `MonitorService'. Response commands (9011-9014) are never answered
%% again, which avoids an acknowledgment loop.
-spec response(packet()) -> {ok, binary()} | ignore.
response(P) ->
    Flag = maps:get(flag, P, undefined),
    CN = maps:get(cn, P, undefined),
    Answer = is_integer(Flag) andalso (Flag band 1) =/= 0
             andalso not response_command(CN),
    case Answer of
        false -> ignore;
        true ->
            case identity(P) of
                {ok, QN, ST, PW, MN} ->
                    {ok, encode(#{segment => response_segment(QN, ST, PW, MN)})};
                error ->
                    ignore
            end
    end.

response_command(<<"9011">>) -> true;
response_command(<<"9012">>) -> true;
response_command(<<"9013">>) -> true;
response_command(<<"9014">>) -> true;
response_command(_) -> false.

identity(P) ->
    Keys = [maps:get(K, P, undefined) || K <- [qn, st, pw, mn]],
    case [V || V <- Keys, is_binary(V)] of
        [QN, ST, PW, MN] -> {ok, QN, ST, PW, MN};
        _ -> error
    end.

response_segment(QN, ST, PW, MN) ->
    <<"QN=", QN/binary, ";ST=", ST/binary, ";CN=", ?RESPONSE_CN/binary,
      ";PW=", PW/binary, ";MN=", MN/binary, ";Flag=4;CP=&&&&">>.

%%%_* Helpers ---------------------------------------------------------------

decimal(Bin) ->
    case decimal_chars(Bin) of
        true -> {ok, binary_to_integer(Bin)};
        false -> error
    end.

decimal_chars(<<>>) -> true;
decimal_chars(<<C, Rest/binary>>) when C >= $0, C =< $9 ->
    decimal_chars(Rest);
decimal_chars(_) -> false.

hex(Bin) ->
    try {ok, binary_to_integer(Bin, 16)}
    catch _:_ -> error
    end.

trim(Bin) ->
    string:trim(Bin, both, " \t\r\n").

pad4(N) ->
    iolist_to_binary(io_lib:format("~4..0B", [N])).

hex4(N) ->
    <<(hexchar((N bsr 12) band 16#F)),
      (hexchar((N bsr 8) band 16#F)),
      (hexchar((N bsr 4) band 16#F)),
      (hexchar(N band 16#F))>>.

hexchar(N) when N < 10 -> $0 + N;
hexchar(N) -> $A + N - 10.