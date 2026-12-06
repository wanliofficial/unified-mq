%% @doc DL/T 376.1 (Q/GDW 376.1 same family) frame codec.
%%
%% Pure functions, no process and no IO.
%%
%% Wire layout (reference go3761 `Frame3761Config' / `computeCs'):
%%
%%   68 | L0 L1 L0 L1 | 68 | Control | A1(2 BE) | A2(2 BE) | A3(1)
%%      | UserData(FLen-6) | CS | 16
%%
%% The length domain is a 2-byte little-endian 16-bit value written twice:
%% `L16 = L0 + (L1 bsl 8)'; the frame length is `FLen = L16 bsr 2' and the low
%% two bits are preserved as `length_flags'. `UserData' begins with the AFN and
%% SEQ bytes (structural positions, not business parsing). The checksum is the
%% arithmetic sum, modulo 256, from the control domain through the user data,
%% covering the 5 address bytes.
-module(dlt376_codec).

-export([checksum/1, frame_size/1, decode/1, encode/1]).

-define(HEAD, 16#68).
-define(TAIL, 16#16).
-define(MIN_FLEN, 6).

-type packet() :: #{frame := binary(), control := 0..255,
                    a1 := 0..65535, a2 := 0..65535, a3 := 0..255,
                    address := binary(), length := pos_integer(),
                    length_flags := 0..3, user_data := binary(),
                    afn := 0..255 | undefined,
                    seq := 0..255 | undefined,
                    checksum := 0..255}.
-export_type([packet/0]).

%%%_* Checksum --------------------------------------------------------------

-spec checksum(binary()) -> 0..255.
checksum(Bin) -> checksum(Bin, 0).

checksum(<<>>, Acc) -> Acc band 16#FF;
checksum(<<B, Rest/binary>>, Acc) -> checksum(Rest, Acc + B).

%%%_* Framing ---------------------------------------------------------------

%% @doc Whole-frame size from the header. `Total = FLen + 8'. `more' means the
%% header itself is still incomplete.
-spec frame_size(binary()) -> {ok, pos_integer()} | more | {error, term()}.
frame_size(<<>>) -> more;
frame_size(<<?HEAD, _/binary>> = Buf) when byte_size(Buf) < ?MIN_FLEN -> more;
frame_size(<<?HEAD, L0, L1, L2, L3, Next, _/binary>>) ->
    case L0 =:= L2 andalso L1 =:= L3 of
        false -> {error, bad_length};
        true -> second_header(Next, L0, L1)
    end;
frame_size(_) -> {error, bad_header}.

second_header(?HEAD, L0, L1) ->
    L16 = L0 + (L1 bsl 8),
    FLen = L16 bsr 2,
    case FLen >= ?MIN_FLEN of
        true -> {ok, FLen + 8};
        false -> {error, bad_length}
    end;
second_header(_Other, _L0, _L1) ->
    {error, bad_second_header}.

%% @doc Decode one whole frame from the front of `Buffer'.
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

decode_frame(<<?HEAD, L0, L1, L2, L3, ?HEAD, Control,
               A1:16/big, A2:16/big, A3, Tail/binary>>) ->
    L16 = L0 + (L1 bsl 8),
    FLen = L16 bsr 2,
    UDLen = FLen - ?MIN_FLEN,
    case Tail of
        <<UserData:UDLen/binary, Cs:8, ?TAIL>> ->
            Addr = <<A1:16/big, A2:16/big, A3>>,
            case checksum(<<Control, Addr/binary, UserData/binary>>) of
                Cs ->
                    {ok, #{frame => <<?HEAD, L0, L1, L2, L3, ?HEAD, Control,
                                     Addr/binary, UserData/binary, Cs, ?TAIL>>,
                           control => Control, a1 => A1, a2 => A2, a3 => A3,
                           address => Addr, length => FLen,
                           length_flags => L16 band 3,
                           user_data => UserData,
                           afn => byte_at(UserData, 0),
                           seq => byte_at(UserData, 1),
                           checksum => Cs}};
                _ ->
                    {error, bad_checksum}
            end;
        _ ->
            {error, bad_footer}
    end.

%% @doc Rebuild a frame from `#{control, a1, a2, a3, user_data}', optionally
%% preserving `length_flags'. Length and checksum are always recomputed.
-spec encode(map()) -> binary().
encode(Map = #{control := Control, a1 := A1, a2 := A2, a3 := A3,
               user_data := UserData}) ->
    FLen = ?MIN_FLEN + byte_size(UserData),
    Flags = maps:get(length_flags, Map, 0) band 3,
    L16 = (FLen bsl 2) bor Flags,
    L0 = L16 band 16#FF,
    L1 = (L16 bsr 8) band 16#FF,
    Addr = <<A1:16/big, A2:16/big, A3>>,
    Cs = checksum(<<Control, Addr/binary, UserData/binary>>),
    <<?HEAD, L0, L1, L0, L1, ?HEAD, Control, A1:16/big, A2:16/big, A3,
      UserData/binary, Cs, ?TAIL>>.

%%%_* Helpers ---------------------------------------------------------------

byte_at(<<B, _/binary>>, 0) -> B;
byte_at(<<_, B, _/binary>>, 1) -> B;
byte_at(_Bin, _Pos) -> undefined.