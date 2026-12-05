%% @doc SL651-2014 frame codec (pure functions, no process/IO).
%%
%% HEX frame layout (aligned with the reference FrameDecoderImpl/MessageHeader):
%%   SOH 7E 7E | center 1 | station 5 | password 2 | function 1 | id+length 2
%%   | STX 02 or SYN 16 [total 12 bits + number 12 bits = 3 bytes] | body L
%%   | end-of-text 1 | CRC16 2
%% The high nibble of id+length is the direction (uplink 0 / downlink 8); the
%% low 12 bits are the BODY length. CRC16 is MODBUS (init 0xFFFF, poly 0xA001)
%% over the whole frame except the trailing 2 bytes, written big-endian.
%%
%% ASCII mode is the same layout encoded as two hex chars per byte, with a
%% single 0x01 SOH. Its CRC is computed over the raw ASCII bytes.
-module(sl651_codec).

-export([crc16/1, frame_size/1, decode/1, encode/1, confirm/2,
         end_byte/1, end_atom/1, function_name/1]).

-type mode() :: hex | ascii.
-type end_sym() :: etx | etb | eot | ack | nak | enq | esc.
-type frame() :: #{mode := mode(), central := binary(), station := binary(),
                   password := binary(), function := byte(),
                   direction := up | down, body := binary(),
                   transmission := m1_m2_m4 | m3,
                   packet := undefined | #{total := pos_integer(),
                                           number := pos_integer()},
                   end_of_text := end_sym(), crc := non_neg_integer()}.
-export_type([frame/0, mode/0, end_sym/0]).

-define(SOH_HEX, 16#7E).
-define(SOH_ASCII, 16#01).
-define(STX, 16#02).
-define(SYN, 16#16).
-define(MAX_BODY, 16#0FFF).

%%%_* CRC -------------------------------------------------------------------

-spec crc16(binary()) -> non_neg_integer().
crc16(Bin) -> crc16(Bin, 16#FFFF).

crc16(<<>>, Crc) -> Crc;
crc16(<<B, Rest/binary>>, Crc0) ->
    crc16(Rest, crc_bits(Crc0 bxor B, 8)).

crc_bits(Crc, 0) -> Crc;
crc_bits(Crc, N) when Crc band 1 =:= 1 ->
    crc_bits((Crc bsr 1) bxor 16#A001, N - 1);
crc_bits(Crc, N) ->
    crc_bits(Crc bsr 1, N - 1).

%%%_* End-of-text -----------------------------------------------------------

end_atom(16#03) -> etx;
end_atom(16#17) -> etb;
end_atom(16#04) -> eot;
end_atom(16#06) -> ack;
end_atom(16#15) -> nak;
end_atom(16#05) -> enq;
end_atom(16#1B) -> esc;
end_atom(_) -> unknown.

end_byte(etx) -> 16#03;
end_byte(etb) -> 16#17;
end_byte(eot) -> 16#04;
end_byte(ack) -> 16#06;
end_byte(nak) -> 16#15;
end_byte(enq) -> 16#05;
end_byte(esc) -> 16#1B.

%%%_* Framing ---------------------------------------------------------------

%% @doc Whole-frame length from the header. `more' means the header itself is
%% still incomplete; anything else is a malformed candidate.
-spec frame_size(binary()) -> {ok, mode(), pos_integer()} | more | {error, term()}.
frame_size(<<?SOH_HEX, ?SOH_HEX, _/binary>> = B) -> frame_size_hex(B);
frame_size(<<?SOH_ASCII, _/binary>> = B) -> frame_size_ascii(B);
frame_size(<<?SOH_HEX>>) -> more;
frame_size(<<?SOH_HEX, _/binary>>) -> {error, bad_soh};
frame_size(<<>>) -> more;
frame_size(_) -> {error, bad_soh}.

frame_size_hex(Bin) ->
    case Bin of
        <<?SOH_HEX, ?SOH_HEX, _Center:1/binary, _Station:5/binary,
          _Password:2/binary, _Function:1/binary, IdLen:16, Start:8,
          _/binary>> ->
            Len = IdLen band ?MAX_BODY,
            case Start of
                ?STX -> {ok, hex, 17 + Len};
                ?SYN -> {ok, hex, 20 + Len};
                _ -> {error, bad_start}
            end;
        _ -> more
    end.

frame_size_ascii(Bin) ->
    case Bin of
        <<?SOH_ASCII, _Center:2/binary, _Station:10/binary, _Password:4/binary,
          _Function:2/binary, IdLen:4/binary, Start:2/binary, _/binary>> ->
            case hex_int(IdLen) of
                {ok, IdLenInt} ->
                    Len = IdLenInt band ?MAX_BODY,
                    case hex_int(Start) of
                        {ok, ?STX} -> {ok, ascii, 31 + 2 * Len};
                        {ok, ?SYN} -> {ok, ascii, 37 + 2 * Len};
                        _ -> {error, bad_start}
                    end;
                error -> {error, bad_idlen}
            end;
        _ -> more
    end.

%%%_* Decode ----------------------------------------------------------------

-spec decode(binary()) -> {ok, frame(), binary()} | more | {error, term()}.
decode(Buffer) ->
    case frame_size(Buffer) of
        {ok, _Mode, Total} when byte_size(Buffer) >= Total ->
            <<Frame:Total/binary, Rest/binary>> = Buffer,
            case decode_frame(Frame) of
                {ok, F} -> {ok, F, Rest};
                {error, _} = E -> E
            end;
        {ok, _Mode, _Total} -> more;
        Other -> Other
    end.

decode_frame(<<?SOH_HEX, ?SOH_HEX, _/binary>> = Frame) ->
    Size = byte_size(Frame),
    Payload = binary:part(Frame, 0, Size - 2),
    <<Crc:16>> = binary:part(Frame, Size - 2, 2),
    case crc16(Payload) of
        Crc ->
            <<?SOH_HEX, ?SOH_HEX, Rest/binary>> = Payload,
            decode_body(Rest, hex, Crc);
        _ -> {error, bad_crc}
    end;
decode_frame(<<?SOH_ASCII, _/binary>> = Frame) ->
    Size = byte_size(Frame),
    Data = binary:part(Frame, 0, Size - 4),
    CrcAscii = binary:part(Frame, Size - 4, 4),
    case {crc16(Data), hex_int(CrcAscii)} of
        {Crc, {ok, Crc}} ->
            RestLen = Size - 1 - 4,
            Rest = binary:part(Frame, 1, RestLen),
            try ascii_hex_to_bin(Rest) of
                Hex -> decode_body(Hex, ascii, Crc)
            catch
                _:_ -> {error, bad_ascii}
            end;
        _ -> {error, bad_crc}
    end;
decode_frame(_) ->
    {error, bad_soh}.

decode_body(Bin, Mode, Crc) ->
    case Bin of
        <<Central:1/binary, Station:5/binary, Password:2/binary,
          Function:8, IdLen:16, Start:8, Tail/binary>> ->
            Direction = direction((IdLen bsr 12) band 16#0F),
            Len = IdLen band ?MAX_BODY,
            decode_tail(Tail, Start, Len, Central, Station, Password,
                        Function, Direction, Mode, Crc);
        _ -> {error, truncated_header}
    end.

decode_tail(Tail, ?STX, Len, C, S, P, F, D, Mode, Crc) ->
    case Tail of
        <<Body:Len/binary, EndByte:8>> ->
            finish(C, S, P, F, D, m1_m2_m4, undefined, Body, EndByte, Mode, Crc);
        _ -> {error, bad_body_length}
    end;
decode_tail(Tail, ?SYN, Len, C, S, P, F, D, Mode, Crc) ->
    case Tail of
        <<Total:12, Number:12, Body:Len/binary, EndByte:8>> ->
            finish(C, S, P, F, D, m3, #{total => Total, number => Number},
                   Body, EndByte, Mode, Crc);
        _ -> {error, bad_body_length}
    end;
decode_tail(_Tail, _Start, _Len, _C, _S, _P, _F, _D, _Mode, _Crc) ->
    {error, bad_start}.

finish(C, S, P, F, D, Transmission, Packet, Body, EndByte, Mode, Crc) ->
    case end_atom(EndByte) of
        unknown -> {error, bad_end};
        EndSym ->
            {ok, #{mode => Mode, central => C, station => S, password => P,
                   function => F, direction => D, body => Body,
                   transmission => Transmission, packet => Packet,
                   end_of_text => EndSym, crc => Crc}}
    end.

direction(8) -> down;
direction(_) -> up.

%%%_* Encode ----------------------------------------------------------------

-spec encode(frame()) -> binary().
encode(#{mode := Mode, central := Central, station := Station,
         password := Password, function := Function, direction := Direction,
         body := Body, transmission := Transmission, packet := Packet,
         end_of_text := EndSym}) ->
    Len = byte_size(Body),
    IdLen = id_len(Direction, Len),
    {Start, Pack} = case Transmission of
                        m1_m2_m4 -> {<<?STX>>, <<>>};
                        m3 ->
                            #{total := Total, number := Number} = Packet,
                            {<<?SYN>>, <<Total:12, Number:12>>}
                    end,
    Core = <<Central/binary, Station/binary, Password/binary, Function:8,
             IdLen:16, Start/binary, Pack/binary, Body/binary,
             (end_byte(EndSym)):8>>,
    case Mode of
        hex ->
            Raw = <<?SOH_HEX, ?SOH_HEX, Core/binary>>,
            <<Raw/binary, (crc16(Raw)):16>>;
        ascii ->
            Raw = <<?SOH_ASCII, (bin_to_ascii_hex(Core))/binary>>,
            <<Raw/binary, (bin_to_ascii_hex(<<(crc16(Raw)):16>>))/binary>>
    end.

%% @doc Build a confirmation frame: same header, downlink direction, empty
%% body. An M3 confirmation is a single STX frame.
-spec confirm(frame(), end_sym()) -> binary().
confirm(Frame, EndSym) ->
    encode(Frame#{direction => down, body => <<>>, transmission => m1_m2_m4,
                  packet => undefined, end_of_text => EndSym}).

id_len(up, Len) -> Len band ?MAX_BODY;
id_len(down, Len) -> 16#8000 bor (Len band ?MAX_BODY).

bin_to_ascii_hex(Bin) ->
    << <<(hexchar(B bsr 4)), (hexchar(B band 16#0F))>> || <<B>> <= Bin >>.

hexchar(N) when N < 10 -> $0 + N;
hexchar(N) -> $A + N - 10.

%%%_* Function names (docs/logs) --------------------------------------------

function_name(16#2F) -> link_maintenance;
function_name(16#30) -> test_report;
function_name(16#31) -> uniform_period_hydrological;
function_name(16#32) -> timing_report;
function_name(16#33) -> additional_report;
function_name(16#34) -> hourly_report;
function_name(16#35) -> manual_setting_report;
function_name(16#36) -> image_report;
function_name(16#37) -> query_realtime;
function_name(16#38) -> query_period;
function_name(16#39) -> query_manual_setting;
function_name(16#3A) -> query_specified_element;
function_name(16#40) -> modify_basic_config;
function_name(16#41) -> read_basic_config;
function_name(16#42) -> modify_parameter;
function_name(16#43) -> read_parameter;
function_name(16#44) -> modify_clock;
function_name(16#45) -> read_clock;
function_name(16#46) -> modify_ic_card;
function_name(16#47) -> read_ic_card;
function_name(16#48) -> modify_password;
function_name(16#49) -> read_password;
function_name(16#4A) -> set_terminal_online;
function_name(16#4B) -> set_terminal_offline;
function_name(16#4C) -> query_terminal_status;
function_name(16#4D) -> reset_terminal;
function_name(16#4E) -> modify_report_interval;
function_name(16#4F) -> read_report_interval;
function_name(16#50) -> modify_report_time;
function_name(16#51) -> read_report_time;
function_name(_) -> unknown.

%%%_* Helpers ---------------------------------------------------------------

hex_int(Bin) ->
    try {ok, binary_to_integer(Bin, 16)}
    catch error:badarg -> error
    end.

ascii_hex_to_bin(Bin) -> ascii_hex_to_bin(Bin, <<>>).

ascii_hex_to_bin(<<>>, Acc) -> Acc;
ascii_hex_to_bin(<<A, B, Rest/binary>>, Acc) ->
    ascii_hex_to_bin(Rest, <<Acc/binary, ((hexval(A) bsl 4) bor hexval(B))>>).

hexval(C) when C >= $0, C =< $9 -> C - $0;
hexval(C) when C >= $A, C =< $F -> C - $A + 10;
hexval(C) when C >= $a, C =< $f -> C - $a + 10.