%% @doc GB/T 32960 (new-energy vehicle) frame codec (pure functions, no process,
%% no IO).
%%
%% On the wire:
%%
%%   23 23 | MsgID(1) | AskID(1) | VIN(17 ASCII) | EncryptMethod(1)
%%         | DataUnitLength(2 BE) | DataUnit(DataUnitLength) | BCC(1)
%%
%% The `##' prefix is fixed and there is no escaping: the frame is self-
%% delimiting through `DataUnitLength', so a `##' inside the data unit is not a
%% frame start. BCC is the byte-wise XOR from MsgID through the last data-unit
%% byte (`[2 .. len-2]'), i.e. the whole frame except the two `#' and the BCC
%% itself.
%%
%% EncryptMethod is carried verbatim (`0x01' none -- the only method this front
%% end can land; RSA/AES bodies are opaque bytes and are rejected as
%% `unsupported_encryption' rather than silently mis-decoded).
-module(jt32960_codec).

-export([bcc/1, verify/1, find_magic/1, check_candidate/1,
         decode/1, encode/1, msg_id_name/1, trim_vin/1]).

-export_type([packet/0]).

-type packet() :: #{msg_id := 0..255,
                    ask_id := 0..255,
                    vin := binary(),
                    encrypt_method := 0..255,
                    data_unit_length := non_neg_integer(),
                    body := binary(),
                    checksum := 0..255,
                    wire_length := non_neg_integer()}.

-define(MAGIC, <<16#23, 16#23>>).

%% 2 magic + 1 msg + 1 ask + 17 vin + 1 method + 2 length = 24.
-define(HEADER_BYTES, 24).
-define(TRAILER_BYTES, 1).
-define(MIN_FRAME, ?HEADER_BYTES + ?TRAILER_BYTES).
-define(MAX_DATA_UNIT, 65531).

%%%_* BCC --------------------------------------------------------------------

%% @doc XOR over `Bin' (the caller passes exactly the BCC-covered range).
-spec bcc(binary()) -> 0..255.
bcc(Bin) -> bcc(Bin, 0).

bcc(<<B, Rest/binary>>, Acc) -> bcc(Rest, Acc bxor B);
bcc(<<>>, Acc) -> Acc.

%% @doc The last byte is the BCC of everything from index 2 up to it.
-spec verify(binary()) -> boolean().
verify(Bin) when byte_size(Bin) >= ?MIN_FRAME ->
    Size = byte_size(Bin),
    Bcc = binary:last(Bin),
    bcc(binary:part(Bin, 2, Size - 3)) =:= Bcc;
verify(_) -> false.

%%%_* Frame boundary ---------------------------------------------------------

-spec find_magic(binary()) -> {non_neg_integer(), 2} | nomatch.
find_magic(Buf) -> binary:match(Buf, ?MAGIC).

%%%_* Candidate --------------------------------------------------------------

%% @doc Validate one complete on-wire frame (`##' ... BCC inclusive).
-spec check_candidate(binary()) -> {ok, packet()} | {error, term()}.
check_candidate(Bin) when byte_size(Bin) >= ?MIN_FRAME ->
    case binary:part(Bin, 0, 2) of
        ?MAGIC ->
            case verify(Bin) of
                false -> {error, bad_checksum};
                true -> decode_inner(Bin)
            end;
        _ -> {error, bad_header}
    end;
check_candidate(_) -> {error, bad_header}.

%%%_* Decode -----------------------------------------------------------------

-spec decode(binary()) -> {ok, packet(), binary()} | more | {error, term()}.
decode(<<16#23, 16#23, _/binary>> = Buffer) ->
    case byte_size(Buffer) < ?HEADER_BYTES of
        true -> more;
        false -> decode_header(Buffer)
    end;
decode(_) -> {error, bad_header}.

decode_header(Buffer) ->
    <<_:2/binary, _MsgId:8, _AskId:8, _Vin:17/binary, _Enc:8,
      Len:16, _/binary>> = Buffer,
    Total = ?HEADER_BYTES + Len + ?TRAILER_BYTES,
    case Len > ?MAX_DATA_UNIT of
        true -> {error, length_mismatch};
        false ->
            case byte_size(Buffer) >= Total of
                false -> more;
                true ->
                    <<Candidate:Total/binary, Rest/binary>> = Buffer,
                    case check_candidate(Candidate) of
                        {ok, Packet} -> {ok, Packet, Rest};
                        {error, _} = E -> E
                    end
            end
    end.

decode_inner(Bin) ->
    <<16#23, 16#23, MsgId:8, AskId:8, Vin:17/binary, Enc:8, Len:16,
      Body:Len/binary, Bcc:8>> = Bin,
    case Enc of
        16#01 ->
            {ok, #{msg_id => MsgId,
                   ask_id => AskId,
                   vin => Vin,
                   encrypt_method => Enc,
                   data_unit_length => Len,
                   body => Body,
                   checksum => Bcc,
                   wire_length => byte_size(Bin)}};
        Other ->
            {error, {unsupported_encryption, Other}}
    end.

%%%_* Encode -----------------------------------------------------------------

%% @doc Build one frame. Used by tests and the reference harness; the front end
%% itself only decodes.
-spec encode(map()) -> binary().
encode(#{msg_id := MsgId, vin := Vin, body := Body} = M) ->
    AskId = maps:get(ask_id, M, 16#FE),
    Enc = maps:get(encrypt_method, M, 16#01),
    PaddedVin = pad_vin(Vin),
    Len = byte_size(Body),
    Covered = <<MsgId:8, AskId:8, PaddedVin/binary, Enc:8, Len:16, Body/binary>>,
    Bcc = bcc(Covered),
    <<?MAGIC/binary, Covered/binary, Bcc:8>>.

pad_vin(Vin) when byte_size(Vin) >= 17 -> binary:part(Vin, 0, 17);
pad_vin(Vin) ->
    Pad = 17 - byte_size(Vin),
    <<Vin/binary, (binary:copy(<<0>>, Pad))/binary>>.

%% @doc Drop trailing NUL padding from a 17-byte VIN field.
-spec trim_vin(binary()) -> binary().
trim_vin(Vin) -> trim_vin(Vin, byte_size(Vin)).

trim_vin(Vin, 0) -> Vin;
trim_vin(Vin, N) ->
    case binary:last(Vin) of
        0 -> trim_vin(binary:part(Vin, 0, N - 1), N - 1);
        _ -> Vin
    end.

%%%_* Names ------------------------------------------------------------------

-spec msg_id_name(0..255) -> binary() | undefined.
msg_id_name(16#01) -> <<"vehicle_login">>;
msg_id_name(16#02) -> <<"realtime_upload">>;
msg_id_name(16#03) -> <<"backfill_upload">>;
msg_id_name(16#04) -> <<"vehicle_logout">>;
msg_id_name(16#05) -> <<"platform_login">>;
msg_id_name(16#06) -> <<"platform_logout">>;
msg_id_name(16#07) -> <<"heartbeat">>;
msg_id_name(16#08) -> <<"time_sync">>;
msg_id_name(16#80) -> <<"query">>;
msg_id_name(16#81) -> <<"settings">>;
msg_id_name(16#82) -> <<"control">>;
msg_id_name(_) -> undefined.
