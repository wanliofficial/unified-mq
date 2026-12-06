%% @doc DL/T 645-2007 frame codec (TCP only).
%%
%% Pure functions, no process and no IO.
%%
%% Wire layout (reference dlt645 `protocol.py' / `protocol.go'):
%%
%%   [Preamble FE*] | 68 | Addr(6) | 68 | Control(1) | DataLen(1)
%%     | Data(DataLen, each byte + 0x33) | CS(1) | 16
%%
%% The preamble is an optional run of 0xFE (the reference caps it at four) and
%% takes no part in the checksum. The address is six BCD bytes transmitted low
%% byte first; `addr_bcd' is the display-order reversal. The data domain is
%% stored with every byte incremented by 0x33 on the wire; `data' is the
%% decoded value (each byte minus 0x33), the application payload. The checksum
%% is the arithmetic sum, modulo 256, from the first 68 through the data
%% domain, covering the address, the second 68, control, data length and the
%% encoded data.
-module(dlt645_codec).

-export([checksum/1, frame_size/1, decode/1, encode/1,
         decode_data/1, encode_data/1]).

-define(HEAD, 16#68).
-define(TAIL, 16#16).
-define(PREAMBLE, 16#FE).
-define(OFFSET, 16#33).
%% 68 + Addr(6) + 68 + Control + DataLen + 0 data + CS + 16 = 12.
-define(MIN_BODY, 12).

-type packet() :: #{preamble_len := non_neg_integer(),
                    addr := binary(),
                    addr_bcd := binary(),
                    control := 0..255,
                    data_len := 0..255,
                    data := binary(),
                    checksum := 0..255,
                    frame := binary()}.
-export_type([packet/0]).

%%%_* Data offset -----------------------------------------------------------

-spec decode_data(binary()) -> binary().
decode_data(Bin) ->
    << <<((B - ?OFFSET) band 16#FF)>> || <<B>> <= Bin >>.

-spec encode_data(binary()) -> binary().
encode_data(Bin) ->
    << <<((B + ?OFFSET) band 16#FF)>> || <<B>> <= Bin >>.

%%%_* Checksum --------------------------------------------------------------

-spec checksum(binary()) -> 0..255.
checksum(Bin) -> checksum(Bin, 0).

checksum(<<>>, Acc) -> Acc band 16#FF;
checksum(<<B, Rest/binary>>, Acc) -> checksum(Rest, Acc + B).

%%%_* Framing ---------------------------------------------------------------

%% @doc Whole-frame size from the header, including any leading 0xFE preamble.
%% `more' means the header (or the leading preamble run) is still incomplete.
-spec frame_size(binary()) -> {ok, pos_integer()} | more | {error, term()}.
frame_size(Buffer) ->
    {PLen, Rest} = strip_preamble(Buffer),
    case Rest of
        <<>> -> more;
        <<?HEAD, _/binary>> when byte_size(Rest) < 10 -> more;
        <<?HEAD, _Addr:6/binary, ?HEAD, _Control, DLen, _/binary>> ->
            {ok, PLen + ?MIN_BODY + DLen};
        <<?HEAD, _Addr:6/binary, _Other, _/binary>> ->
            {error, bad_second_header};
        _ ->
            {error, bad_header}
    end.

%% @doc Decode one whole frame from the front of `Buffer'.
-spec decode(binary()) -> {ok, packet(), binary()} | more | {error, term()}.
decode(Buffer) ->
    {PLen, Rest} = strip_preamble(Buffer),
    case frame_size(Buffer) of
        {ok, Total} when byte_size(Buffer) >= Total ->
            BodyLen = Total - PLen,
            <<Body:BodyLen/binary, Tail/binary>> = Rest,
            case decode_body(Body, PLen, Tail) of
                {ok, P} -> {ok, P, Tail};
                {error, _} = E -> E
            end;
        {ok, _Total} -> more;
        Other -> Other
    end.

decode_body(<<?HEAD, Addr:6/binary, ?HEAD, Control, DLen,
              Enc:DLen/binary, Cs, ?TAIL>>, PLen, _Tail) ->
    Expected = checksum(<<?HEAD, Addr/binary, ?HEAD, Control, DLen,
                          Enc/binary>>),
    case Expected =:= Cs of
        true ->
            {ok, #{preamble_len => PLen,
                   addr => Addr,
                   addr_bcd => reverse(Addr),
                   control => Control,
                   data_len => DLen,
                   data => decode_data(Enc),
                   checksum => Cs,
                   frame => <<?HEAD, Addr/binary, ?HEAD, Control, DLen,
                              Enc/binary, Cs, ?TAIL>>}};
        false ->
            {error, bad_checksum}
    end;
decode_body(_Body, _PLen, _Tail) ->
    {error, bad_footer}.

%% @doc Rebuild a frame from `#{addr, control, data}'. The data length and
%% checksum are recomputed; the preamble is not emitted.
-spec encode(map()) -> binary().
encode(#{addr := Addr, control := Control, data := Data})
  when byte_size(Addr) =:= 6 ->
    Enc = encode_data(Data),
    Body = <<?HEAD, Addr/binary, ?HEAD, Control, (byte_size(Enc)),
             Enc/binary>>,
    Cs = checksum(Body),
    <<Body/binary, Cs, ?TAIL>>.

%%%_* Helpers ---------------------------------------------------------------

%% Strip the optional 0xFE preamble, returning its length and the rest.
strip_preamble(Buffer) -> strip_preamble(Buffer, 0).

strip_preamble(<<?PREAMBLE, Rest/binary>>, N) ->
    strip_preamble(Rest, N + 1);
strip_preamble(Rest, N) ->
    {N, Rest}.

reverse(Bin) -> reverse(Bin, <<>>).

reverse(<<>>, Acc) -> Acc;
reverse(<<B, Rest/binary>>, Acc) -> reverse(Rest, <<B, Acc/binary>>).