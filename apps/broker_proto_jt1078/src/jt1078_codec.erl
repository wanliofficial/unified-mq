%% @doc JT/T 1078-2016 realtime media packet codec (pure functions, no process,
%% no IO).
%%
%% A media packet on the wire (big-endian words):
%%
%%   30 31 63 64 | V/P/X/CC(1) | M/PT(1) | SN(2) | SIM(BCD[SimBytes])
%%     | Channel(1) | DataType/Subpackage(1)
%%     | [Timestamp(8)]          (absent when DataType = 4 transparent)
%%     | [LastIFrameInterval(2) | LastFrameInterval(2)]  (video only: 0..2)
%%     | BodyLen(2) | Body(BodyLen)
%%
%% V/P/X/CC is 0x81 (V=2,P=0,X=0,CC=1). M is the complete-frame boundary flag,
%% PT the payload type. DataType: 0=I, 1=P, 2=B, 3=audio, 4=transparent.
%% Subpackage: 0=atomic, 1=first, 2=middle, 3=last.
%%
%% There is no escape, no checksum and no padding: packets are back-to-back and
%% are framed only by the 30 31 63 64 magic and the length word. `SimBytes' is
%% 6 for JT/T 1078-2016 and 10 for the Guangdong variant; every offset after
%% the SIM shifts accordingly.
-module(jt1078_codec).

-export([packet_length/2, decode/1, decode/2, encode/1, is_magic/1]).

-export_type([packet/0]).

-define(MAGIC, 16#30, 16#31, 16#63, 16#64).

-type packet() :: #{magic := binary(),
                    v := 0..3,
                    p := 0..1,
                    x := 0..1,
                    cc := 0..15,
                    m := boolean(),
                    pt := 0..127,
                    sn := 0..65535,
                    sim := binary(),
                    channel := 0..255,
                    data_type := 0..15,
                    subpackage := 0..15,
                    timestamp => non_neg_integer(),
                    last_iframe_interval => 0..65535,
                    last_frame_interval => 0..65535,
                    body_len := non_neg_integer(),
                    body := binary(),
                    header_len := non_neg_integer()}.

-spec is_magic(binary()) -> boolean().
is_magic(<<?MAGIC, _/binary>>) -> true;
is_magic(_) -> false.

%% @doc Total packet length (header + body) implied by the header at the front
%% of `Bin'. `more' when the header is not yet complete; `{error, bad_data_type}'
%% for an unsupported DataType nibble (the framer resyncs on that).
-spec packet_length(binary(), pos_integer()) ->
          {ok, non_neg_integer()} | more | {error, term()}.
packet_length(Bin, SimBytes) when byte_size(Bin) >= 10 + SimBytes ->
    A = 10 + SimBytes,
    DataType = (binary:at(Bin, A - 1)) bsr 4,
    case length_offset(DataType, A) of
        {ok, LO} when byte_size(Bin) >= LO + 2 ->
            <<_:LO/binary, BodyLen:16, _/binary>> = Bin,
            {ok, LO + 2 + BodyLen};
        {ok, _LO} ->
            more;
        {error, _} = E ->
            E
    end;
packet_length(_, _) ->
    more.

%% Length-word offset, given the position A just past the DataType/Subpackage
%% byte. Video carries timestamp + two intervals, audio carries timestamp only,
%% transparent carries neither.
length_offset(4, A) -> {ok, A};
length_offset(3, A) -> {ok, A + 8};
length_offset(DT, A) when DT =:= 0; DT =:= 1; DT =:= 2 -> {ok, A + 12};
length_offset(_, _) -> {error, bad_data_type}.

-spec decode(binary()) -> {ok, packet(), binary()} | more | {error, term()}.
decode(Bin) -> decode(Bin, 6).

-spec decode(binary(), pos_integer()) ->
          {ok, packet(), binary()} | more | {error, term()}.
decode(<<>>, _SimBytes) ->
    more;
decode(Bin, SimBytes) ->
    case is_magic(Bin) of
        false -> {error, bad_magic};
        true ->
            case packet_length(Bin, SimBytes) of
                {ok, Total} ->
                    case Bin of
                        <<Cand:Total/binary, Rest/binary>> ->
                            case parse(Cand, SimBytes) of
                                {ok, Packet} -> {ok, Packet, Rest};
                                {error, _} = E -> E
                            end;
                        _ ->
                            more
                    end;
                Other ->
                    Other
            end
    end.

parse(Bin, SimBytes) ->
    try
        <<?MAGIC, Vpxcc:8, Mpt:8, Sn:16,
          Sim:SimBytes/binary, Channel:8, Dtype:8, Rest/binary>> = Bin,
        DataType = Dtype bsr 4,
        Sub = Dtype band 16#0F,
        Base = #{magic => <<?MAGIC>>,
                 v => (Vpxcc bsr 6) band 3,
                 p => (Vpxcc bsr 5) band 1,
                 x => (Vpxcc bsr 4) band 1,
                 cc => Vpxcc band 16#0F,
                 m => (Mpt band 16#80) =/= 0,
                 pt => Mpt band 16#7F,
                 sn => Sn,
                 sim => Sim,
                 channel => Channel,
                 data_type => DataType,
                 subpackage => Sub},
        case DataType of
            DT when DT =:= 0; DT =:= 1; DT =:= 2 ->
                <<Ts:64, LastI:16, LastF:16, BodyLen:16, Body:BodyLen/binary>> = Rest,
                {ok, Base#{timestamp => Ts,
                           last_iframe_interval => LastI,
                           last_frame_interval => LastF,
                           body_len => BodyLen, body => Body,
                           header_len => byte_size(Bin) - BodyLen}};
            3 ->
                <<Ts:64, BodyLen:16, Body:BodyLen/binary>> = Rest,
                {ok, Base#{timestamp => Ts,
                           body_len => BodyLen, body => Body,
                           header_len => byte_size(Bin) - BodyLen}};
            4 ->
                <<BodyLen:16, Body:BodyLen/binary>> = Rest,
                {ok, Base#{body_len => BodyLen, body => Body,
                           header_len => byte_size(Bin) - BodyLen}}
        end
    catch
        _:_ -> {error, bad_header}
    end.

%% @doc Build a media packet. `sim' is the raw SIM bytes; `body' the opaque
%% media body. Timestamp/intervals are required for the data types that carry
%% them. Used by tests to pin vectors and round-trip.
-spec encode(map()) -> binary().
encode(#{sim := Sim, channel := Channel, data_type := DataType,
         subpackage := Sub, pt := Pt, m := M, sn := Sn, body := Body} = Map) ->
    Vpxcc = maps:get(vpxcc, Map, 16#81),
    Mpt = (bool_int(M) bsl 7) bor (Pt band 16#7F),
    Dtype = ((DataType band 16#0F) bsl 4) bor (Sub band 16#0F),
    Fields = case DataType of
                 DT when DT =:= 0; DT =:= 1; DT =:= 2 ->
                     <<(maps:get(timestamp, Map)):64,
                       (maps:get(last_iframe_interval, Map, 0)):16,
                       (maps:get(last_frame_interval, Map, 0)):16>>;
                 3 ->
                     <<(maps:get(timestamp, Map)):64>>;
                 4 ->
                     <<>>
             end,
    <<?MAGIC, Vpxcc:8, Mpt:8, Sn:16, Sim/binary, Channel:8, Dtype:8,
      Fields/binary, (byte_size(Body)):16, Body/binary>>.

bool_int(true) -> 1;
bool_int(false) -> 0.