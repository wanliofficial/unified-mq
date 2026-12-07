%% @doc JT/T 905 (taxi) frame codec (pure functions, no process, no IO).
%%
%% On the wire:
%%
%%   7E | MsgID(2 BE) | DataLength(2 BE) | ISU(6 BCD) | MsgNum(2 BE)
%%      | Body(DataLength) | CheckCode(1 XOR) | 7E
%%
%% The body is escaped on the wire: 0x7D 0x01 -> 0x7D, 0x7D 0x02 -> 0x7E, so a
%% bare 0x7E only ever appears at the two delimiters. The checksum is the
%% byte-wise XOR from MsgID through the body, excluding both delimiters and the
%% checksum itself. Unlike JT/T 808 there is no 2019 header and no split-packet
%% item; ISU is a 6-byte BCD identifier, not a secret.
-module(jt905_codec).

-export([escape/1, unescape/1, xor_checksum/1, verify/1,
         find_close/1, check_candidate/1, decode/1, encode/1,
         msg_id_name/1]).

-export_type([packet/0]).

-type packet() :: #{msg_id := 0..65535,
                    isu := binary(),
                    msg_num := 0..65535,
                    body := binary(),
                    body_len := non_neg_integer(),
                    checksum := 0..255}.

-define(DELIM, 16#7E).
-define(ESC, 16#7D).
-define(ISU_BYTES, 6).

%%%_* Escape -----------------------------------------------------------------

-spec escape(binary()) -> binary().
escape(Bin) -> escape(Bin, <<>>).

escape(<<>>, Acc) -> Acc;
escape(<<?ESC, Rest/binary>>, Acc) -> escape(Rest, <<Acc/binary, ?ESC, 16#01>>);
escape(<<?DELIM, Rest/binary>>, Acc) -> escape(Rest, <<Acc/binary, ?ESC, 16#02>>);
escape(<<B, Rest/binary>>, Acc) -> escape(Rest, <<Acc/binary, B>>).

-spec unescape(binary()) -> binary().
unescape(Bin) -> unescape(Bin, <<>>).

unescape(<<>>, Acc) -> Acc;
unescape(<<?ESC, 16#01, Rest/binary>>, Acc) -> unescape(Rest, <<Acc/binary, ?ESC>>);
unescape(<<?ESC, 16#02, Rest/binary>>, Acc) -> unescape(Rest, <<Acc/binary, ?DELIM>>);
unescape(<<B, Rest/binary>>, Acc) -> unescape(Rest, <<Acc/binary, B>>).

%%%_* Checksum ---------------------------------------------------------------

-spec xor_checksum(binary()) -> 0..255.
xor_checksum(Bin) -> xor_checksum(Bin, 0).

xor_checksum(<<B, Rest/binary>>, Acc) -> xor_checksum(Rest, Acc bxor B);
xor_checksum(<<>>, Acc) -> Acc.

-spec verify(binary()) -> boolean().
verify(Bin) when byte_size(Bin) >= 1 ->
    Cs = binary:last(Bin),
    Body = binary:part(Bin, 0, byte_size(Bin) - 1),
    xor_checksum(Body) =:= Cs;
verify(_) -> false.

%%%_* Frame boundary ---------------------------------------------------------

-spec find_close(binary()) -> nomatch | {non_neg_integer(), 1}.
find_close(Buf) when byte_size(Buf) < 2 -> nomatch;
find_close(Buf) ->
    binary:match(Buf, <<?DELIM>>, [{scope, {1, byte_size(Buf) - 1}}]).

%%%_* Candidate --------------------------------------------------------------

-spec check_candidate(binary()) -> {ok, packet()} | {error, term()}.
check_candidate(Bin) when byte_size(Bin) >= 2 ->
    case {binary:first(Bin), binary:last(Bin)} of
        {?DELIM, ?DELIM} ->
            Inner0 = binary:part(Bin, 1, byte_size(Bin) - 2),
            Inner = unescape(Inner0),
            case verify(Inner) of
                false -> {error, bad_checksum};
                true -> decode_inner(Inner)
            end;
        _ -> {error, bad_header}
    end;
check_candidate(_) -> {error, bad_header}.

-spec decode(binary()) -> {ok, packet(), binary()} | more | {error, term()}.
decode(Buffer) ->
    case Buffer of
        <<?DELIM, _/binary>> ->
            case find_close(Buffer) of
                nomatch -> more;
                {EndRel, _} ->
                    End = EndRel + 1,
                    <<Candidate:End/binary, Rest/binary>> = Buffer,
                    case check_candidate(Candidate) of
                        {ok, Packet} -> {ok, Packet, Rest};
                        {error, _} = E -> E
                    end
            end;
        _ -> {error, bad_header}
    end.

decode_inner(<<MsgId:16, Len:16, Isu:?ISU_BYTES/binary, MsgNum:16,
               Body:Len/binary, Cs:8>>) ->
    {ok, #{msg_id => MsgId,
           isu => Isu,
           msg_num => MsgNum,
           body => Body,
           body_len => Len,
           checksum => Cs}};
decode_inner(_) -> {error, length_mismatch}.

%%%_* Encode -----------------------------------------------------------------

-spec encode(map()) -> binary().
encode(#{msg_id := MsgId, isu := Isu, msg_num := MsgNum, body := Body}) ->
    Len = byte_size(Body),
    Inner = <<MsgId:16, Len:16, Isu:?ISU_BYTES/binary, MsgNum:16, Body/binary>>,
    Cs = xor_checksum(Inner),
    <<?DELIM, (escape(<<Inner/binary, Cs:8>>))/binary, ?DELIM>>.

%%%_* Names ------------------------------------------------------------------

-spec msg_id_name(0..65535) -> binary() | undefined.
msg_id_name(16#0001) -> <<"isu_general_reply">>;
msg_id_name(16#8001) -> <<"center_general_reply">>;
msg_id_name(16#0002) -> <<"isu_heartbeat">>;
msg_id_name(16#0100) -> <<"terminal_register">>;
msg_id_name(16#8100) -> <<"terminal_register_reply">>;
msg_id_name(16#0003) -> <<"terminal_deregister">>;
msg_id_name(16#0102) -> <<"terminal_auth">>;
msg_id_name(16#0200) -> <<"location_report">>;
msg_id_name(16#0201) -> <<"location_query_reply">>;
msg_id_name(16#0202) -> <<"location_track_report">>;
msg_id_name(16#0203) -> <<"location_backfill">>;
msg_id_name(16#0301) -> <<"event_report">>;
msg_id_name(16#0302) -> <<"question_reply">>;
msg_id_name(16#0500) -> <<"vehicle_control_reply">>;
msg_id_name(16#0700) -> <<"tachograph_data_upload">>;
msg_id_name(16#0701) -> <<"electronic_waybill_upload">>;
msg_id_name(16#0702) -> <<"driver_identity_upload">>;
msg_id_name(16#8B00) -> <<"text_dispatch">>;
msg_id_name(16#8B01) -> <<"event_setup">>;
msg_id_name(16#8B0A) -> <<"area_setup">>;
msg_id_name(16#8B0B) -> <<"area_delete">>;
msg_id_name(_) -> undefined.
