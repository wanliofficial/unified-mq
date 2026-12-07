%% @doc JT/T 809 (2011/2019) platform-to-platform frame codec (pure functions,
%% no process, no IO).
%%
%% On the wire:
%%
%%   5B | MsgLength(4 BE) | MsgSN(4 BE) | BusinessType(2 BE)
%%      | MsgGNSSCENTERID(4 BE) | Version(3) | EncryptFlag(1)
%%      | EncryptKey(4 BE) | [Time(8 BCD) when 2019]
%%      | Body(MsgLength - fixed) | CRC16(2 BE) | 5D
%%
%% Everything between the two delimiters is escaped: 0x5B -> 5A 01, 0x5A ->
%% 5A 02, 0x5D -> 5E 01, 0x5E -> 5E 02, so a bare 0x5B/0x5D only ever appears
%% at a frame boundary. MsgLength is the length of the *unescaped* frame,
%% including both delimiters and the CRC. The CRC is CRC-16/CCITT-FALSE (poly
%% 0x1021, init 0xFFFF, no reflection, no final XOR) over the header and body.
%%
%% The 2019 revision inserts an 8-byte UTC time after EncryptKey; because the
%% wire format does not otherwise advertise which revision a peer speaks, the
%% caller selects it (`version2019', default false).
-module(jt809_codec).

-export([escape/1, unescape/1, crc16/1, verify/1,
         find_end/1, check_candidate/1, check_candidate/2,
         decode/1, decode/2, encode/1, body_meta/2]).

-export_type([packet/0]).

-type packet() :: #{version2019 := boolean(),
                    msg_length := non_neg_integer(),
                    msg_sn := non_neg_integer(),
                    business_type := 0..65535,
                    gnss_center_id := non_neg_integer(),
                    version := binary(),
                    encrypt_flag := 0..255,
                    encrypt_key := non_neg_integer(),
                    time => binary() | undefined,
                    body := binary(),
                    body_len := non_neg_integer(),
                    checksum := 0..65535,
                    wire_length := non_neg_integer()}.

-define(BEGIN, 16#5B).
-define(END, 16#5D).

-define(HEADER_2011, 22).
-define(HEADER_2019, 30).
-define(FIXED_2011, 26).   %% begin + header + CRC + end
-define(FIXED_2019, 34).

%%%_* Escape -----------------------------------------------------------------

-spec escape(binary()) -> binary().
escape(Bin) -> escape(Bin, <<>>).

escape(<<>>, Acc) -> Acc;
escape(<<?BEGIN, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, 16#5A, 16#01>>);
escape(<<16#5A, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, 16#5A, 16#02>>);
escape(<<?END, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, 16#5E, 16#01>>);
escape(<<16#5E, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, 16#5E, 16#02>>);
escape(<<B, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, B>>).

-spec unescape(binary()) -> binary().
unescape(Bin) -> unescape(Bin, <<>>).

unescape(<<>>, Acc) -> Acc;
unescape(<<16#5A, 16#01, Rest/binary>>, Acc) ->
    unescape(Rest, <<Acc/binary, ?BEGIN>>);
unescape(<<16#5A, 16#02, Rest/binary>>, Acc) ->
    unescape(Rest, <<Acc/binary, 16#5A>>);
unescape(<<16#5E, 16#01, Rest/binary>>, Acc) ->
    unescape(Rest, <<Acc/binary, ?END>>);
unescape(<<16#5E, 16#02, Rest/binary>>, Acc) ->
    unescape(Rest, <<Acc/binary, 16#5E>>);
unescape(<<B, Rest/binary>>, Acc) ->
    unescape(Rest, <<Acc/binary, B>>).

%%%_* CRC --------------------------------------------------------------------

%% @doc CRC-16/CCITT-FALSE over `Bin'.
-spec crc16(binary()) -> 0..65535.
crc16(Bin) -> crc16(Bin, 16#FFFF).

crc16(<<>>, Acc) -> Acc;
crc16(<<B, Rest/binary>>, Acc) ->
    crc16(Rest, crc_byte(Acc bxor (B bsl 8), 8)).

crc_byte(Crc, 0) -> Crc band 16#FFFF;
crc_byte(Crc, N) when (Crc band 16#8000) =/= 0 ->
    crc_byte(((Crc bsl 1) bxor 16#1021) band 16#FFFF, N - 1);
crc_byte(Crc, N) ->
    crc_byte((Crc bsl 1) band 16#FFFF, N - 1).

%% @doc The last two bytes are the big-endian CRC of everything before them.
-spec verify(binary()) -> boolean().
verify(Bin) when byte_size(Bin) >= 2 ->
    Size = byte_size(Bin),
    Data = binary:part(Bin, 0, Size - 2),
    <<Crc:16>> = binary:part(Bin, Size - 2, 2),
    crc16(Data) =:= Crc;
verify(_) -> false.

%%%_* Frame boundary ---------------------------------------------------------

%% @doc Find the next bare 0x5D after the opening 0x5B (scope from index 1).
-spec find_end(binary()) -> nomatch | {non_neg_integer(), 1}.
find_end(Buf) when byte_size(Buf) < 2 -> nomatch;
find_end(Buf) ->
    binary:match(Buf, <<?END>>, [{scope, {1, byte_size(Buf) - 1}}]).

%%%_* Candidate validation ---------------------------------------------------

-spec check_candidate(binary()) -> {ok, packet()} | {error, term()}.
check_candidate(Bin) -> check_candidate(Bin, false).

%% @doc Validate one on-wire candidate (5B ... 5D inclusive): unescape, check
%% the length and CRC, then parse the header and body.
-spec check_candidate(binary(), boolean()) ->
          {ok, packet()} | {error, term()}.
check_candidate(Bin, Version2019) when byte_size(Bin) >= 2 ->
    case {binary:first(Bin), binary:last(Bin)} of
        {?BEGIN, ?END} ->
            Inner = binary:part(Bin, 1, byte_size(Bin) - 2),
            Unescaped = unescape(Inner),
            Frame = <<?BEGIN, Unescaped/binary, ?END>>,
            case verify(Unescaped) of
                false -> {error, bad_checksum};
                true -> decode_inner(Frame, Version2019)
            end;
        _ -> {error, bad_header}
    end;
check_candidate(_, _) -> {error, bad_header}.

%%%_* Decode -----------------------------------------------------------------

-spec decode(binary()) -> {ok, packet(), binary()} | more | {error, term()}.
decode(Buffer) -> decode(Buffer, false).

%% @doc Decode one frame from the front of `Buffer'.
-spec decode(binary(), boolean()) ->
          {ok, packet(), binary()} | more | {error, term()}.
decode(Buffer, Version2019) ->
    case Buffer of
        <<?BEGIN, _/binary>> ->
            case find_end(Buffer) of
                nomatch -> more;
                {EndRel, _} ->
                    End = EndRel + 1,
                    <<Candidate:End/binary, Rest/binary>> = Buffer,
                    case check_candidate(Candidate, Version2019) of
                        {ok, Packet} -> {ok, Packet, Rest};
                        {error, _} = E -> E
                    end
            end;
        _ -> {error, bad_header}
    end.

decode_inner(Frame, Version2019) ->
    Len = byte_size(Frame),
    Unescaped = binary:part(Frame, 1, Len - 2),
    Fixed = case Version2019 of true -> ?FIXED_2019; false -> ?FIXED_2011 end,
    case Unescaped of
        <<MsgLength:32, _/binary>> when MsgLength =:= Len, Len >= Fixed ->
            BodyLen = Len - Fixed,
            HeaderLen = byte_size(Unescaped) - 2 - BodyLen,
            <<Header:HeaderLen/binary, Body:BodyLen/binary, Crc:16>> = Unescaped,
            parse_header(Header, Body, BodyLen, Crc, Len, Version2019);
        _ ->
            {error, length_mismatch}
    end.

parse_header(<<MsgLength:32, MsgSN:32, BizType:16, Gin:32, Version:3/binary,
               Enc:8, Key:32, Rest/binary>>, Body, BodyLen, Crc, Len,
             Version2019) ->
    {Time, Tail} = case Version2019 of
                       true when byte_size(Rest) >= 8 ->
                           <<T:8/binary, R/binary>> = Rest,
                           {T, R};
                       true ->
                           {undefined, Rest};
                       false ->
                           {undefined, Rest}
                   end,
    case byte_size(Tail) of
        0 ->
            {ok, #{version2019 => Version2019,
                   msg_length => MsgLength,
                   msg_sn => MsgSN,
                   business_type => BizType,
                   gnss_center_id => Gin,
                   version => Version,
                   encrypt_flag => Enc,
                   encrypt_key => Key,
                   time => Time,
                   body => Body,
                   body_len => BodyLen,
                   checksum => Crc,
                   wire_length => Len}};
        _ ->
            {error, length_mismatch}
    end;
parse_header(_, _, _, _, _, _) ->
    {error, bad_header}.

%%%_* Body metadata ----------------------------------------------------------

%% @doc Pull the vehicle/sub-business prefix used by the exchange business
%% types. The sub-body itself is deliberately opaque (ADR-045): this front end
%% lands bytes, it does not model 809 business objects.
-spec body_meta(0..65535, binary()) -> map().
body_meta(BizType, Body) ->
    case exchange(BizType) andalso byte_size(Body) >= 24 of
        true ->
            <<VehicleNo:21/binary, Color:8, SubType:16, _/binary>> = Body,
            #{vehicle_no => VehicleNo,
              vehicle_color => Color,
              sub_business_type => SubType};
        false ->
            #{}
    end.

%% Business types whose body begins with VehicleNo(21) + Color(1) + SubType(2).
exchange(16#1200) -> true;
exchange(16#1300) -> true;
exchange(16#1400) -> true;
exchange(16#1500) -> true;
exchange(16#1600) -> true;
exchange(16#9200) -> true;
exchange(16#9300) -> true;
exchange(16#9400) -> true;
exchange(16#9500) -> true;
exchange(16#9600) -> true;
exchange(_) -> false.

%%%_* Encode -----------------------------------------------------------------

%% @doc Build one frame. Used by tests and by the reference harness; the front
%% end itself only decodes.
-spec encode(map()) -> binary().
encode(#{msg_sn := MsgSN, business_type := BizType,
         gnss_center_id := Gin, body := Body} = M) ->
    Version2019 = maps:get(version2019, M, false),
    Version = maps:get(version, M, <<1, 0, 0>>),
    Enc = maps:get(encrypt_flag, M, 0),
    Key = maps:get(encrypt_key, M, 0),
    TimeBin = case Version2019 of
                  true -> maps:get(time, M, <<0:64>>);
                  false -> <<>>
              end,
    Fixed = case Version2019 of true -> ?FIXED_2019; false -> ?FIXED_2011 end,
    Len = Fixed + byte_size(Body),
    Header = <<Len:32, MsgSN:32, BizType:16, Gin:32, Version/binary, Enc:8,
               Key:32, TimeBin/binary>>,
    Crc = crc16(<<Header/binary, Body/binary>>),
    <<?BEGIN, (escape(<<Header/binary, Body/binary, Crc:16>>))/binary, ?END>>.
