%% @doc The OSCORE security context, derived from one `users' record.
%%
%% Everything here is pure: hex parsing, validation, HKDF-SHA-256, and the
%% AEAD nonce. No process, no file, no clock. The store owns lifetimes; this
%% module only answers "given these parameters, what are the keys?".
%%
%% Parameters (RFC 8613 3.1) come from `broker_security.users' as an `oscore'
%% sub-map next to `password'/`token', so there is no second credential store:
%%
%% ```
%% {<<"dev-01">>, #{tenant_id => <<"t1">>,
%%                  oscore => #{master_secret => "0102...0f10",  %% 16 bytes, hex
%%                              master_salt   => "9e7c...",       %% 0..16 bytes
%%                              id_context    => "",              %% 0..255 bytes
%%                              local_id      => "01",            %% broker SID, <= 7
%%                              peer_id       => "",              %% device SID, <= 7
%%                              replay_window => 32}}}
%% ```
%%
%% The Master Secret is **explicit** and never derived from a password:
%% RFC 8613 12.3 requires it to have a good amount of randomness, which a
%% password does not provide. A missing/invalid parameter fails the boot
%% (`{stop, {oscore_config, Reason}}`), because guessing a default would
%% silently weaken the context.
%%
%% `local_id' is the broker's Sender ID and `peer_id' the device's. A client
%% config swaps them, which is the one thing easy to get backwards; the RFC
%% test vectors (C.1-C.3) pin the direction.
-module(coap_oscore_context).

-export([from_map/1,
         sender_key/1, recipient_key/1, common_iv/1,
         local_id/1, peer_id/1, id_context/1,
         master_secret/1, master_salt/1,
         fingerprint/1, replay_window/1, name/1,
         nonce/3, hkdf/4]).

-export_type([context/0]).

-type context() :: #{master_secret := binary(), master_salt := binary(),
                     id_context := binary(), local_id := binary(),
                     peer_id := binary(), sender_key := <<_:128>>,
                     recipient_key := <<_:128>>, common_iv := <<_:104>>,
                     fingerprint := <<_:64>>, replay_window := 1..63,
                     name => binary()}.

-define(ALG_AEAD, 10).          %% COSE alg 10 = AES-CCM-16-64-128
-define(SECRET_BYTES, 16).
-define(MAX_ID_BYTES, 7).       %% nonce pads the ID to 7 bytes
-define(MAX_SALT_BYTES, 16).
-define(MAX_ID_CONTEXT_BYTES, 255).
-define(DEFAULT_REPLAY_WINDOW, 32).
-define(MAX_REPLAY_WINDOW, 63). %% one bit per slot in a 64-bit map

%%%_* Construction ---------------------------------------------------------

-spec from_map(map()) -> {ok, context()} | {error, term()}.
from_map(Map) when is_map(Map) ->
    with_hex([{master_secret, required},
              {master_salt, optional},
              {id_context, optional},
              {local_id, required},
              {peer_id, required}], Map,
             fun(#{master_secret := Secret, master_salt := Salt,
                   id_context := IdContext, local_id := LocalId,
                   peer_id := PeerId}) ->
                 validate(Secret, Salt, IdContext, LocalId, PeerId,
                          maps:get(name, Map, undefined), Map)
             end).

validate(Secret, Salt, IdContext, LocalId, PeerId, Name, Map) ->
    Checks = [{byte_size(Secret) =:= ?SECRET_BYTES,
               {bad_length, master_secret, ?SECRET_BYTES}},
              {byte_size(Salt) =< ?MAX_SALT_BYTES,
               {bad_length, master_salt, ?MAX_SALT_BYTES}},
              {byte_size(IdContext) =< ?MAX_ID_CONTEXT_BYTES,
               {bad_length, id_context, ?MAX_ID_CONTEXT_BYTES}},
              {byte_size(LocalId) =< ?MAX_ID_BYTES,
               {id_too_long, local_id}},
              {byte_size(PeerId) =< ?MAX_ID_BYTES,
               {id_too_long, peer_id}}],
    case first_failure(Checks) of
        ok ->
            Window = maps:get(replay_window, Map, ?DEFAULT_REPLAY_WINDOW),
            case is_integer(Window) andalso Window >= 1 andalso
                 Window =< ?MAX_REPLAY_WINDOW of
                true ->
                    {ok, derive(#{master_secret => Secret, master_salt => Salt,
                                  id_context => IdContext, local_id => LocalId,
                                  peer_id => PeerId, name => Name,
                                  replay_window => Window})};
                false ->
                    {error, {bad_replay_window, Window}}
            end;
        {error, _} = Error ->
            Error
    end.

first_failure([]) -> ok;
first_failure([{true, _} | Rest]) -> first_failure(Rest);
first_failure([{false, Reason} | _]) -> {error, Reason}.

derive(#{master_secret := Secret, master_salt := Salt, id_context := IdContext,
         local_id := LocalId, peer_id := PeerId} = Ctx) ->
    SenderKey = derive_key(Salt, Secret, LocalId, IdContext, <<"Key">>, 16),
    RecipientKey = derive_key(Salt, Secret, PeerId, IdContext, <<"Key">>, 16),
    CommonIV = derive_key(Salt, Secret, <<>>, IdContext, <<"IV">>, 13),
    Ctx#{sender_key => SenderKey,
         recipient_key => RecipientKey,
         common_iv => CommonIV,
         fingerprint => fingerprint([Secret, Salt, IdContext, LocalId, PeerId])}.

%% RFC 8613 3.2.1: HKDF(salt = Master Salt, IKM = Master Secret, info, L),
%% with info = [id, id_context | nil, alg_aead, type, L].
derive_key(Salt, Secret, Id, IdContext, Type, L) ->
    IdContextField = case IdContext of
                         <<>> -> null;
                         _ -> IdContext
                     end,
    Info = coap_oscore_cbor:encode(
             [Id, IdContextField, ?ALG_AEAD, {text, Type}, L]),
    hkdf(Salt, Secret, Info, L).

%% @doc HKDF-SHA-256 (RFC 5869). OTP 29's `crypto' has HMAC but no HKDF, so
%% Extract and Expand are three lines each and are pinned by RFC 5869 A.1-A.3.
%%
%% An empty salt is `HashLen' zero bytes (RFC 5869 2.2), not the empty string:
%% that is exactly the C.2 vector ("default Master Salt").
-spec hkdf(binary(), binary(), binary(), non_neg_integer()) -> binary().
hkdf(Salt0, IKM, Info, L) ->
    Salt = case Salt0 of
               <<>> -> <<0:256>>;
               _ -> Salt0
           end,
    PRK = crypto:mac(hmac, sha256, Salt, IKM),
    expand(PRK, Info, L, <<>>, <<>>, 1).

expand(_PRK, _Info, L, _T, Acc, _N) when byte_size(Acc) >= L ->
    binary:part(Acc, 0, L);
expand(PRK, Info, L, T, Acc, N) ->
    T1 = crypto:mac(hmac, sha256, PRK, <<T/binary, Info/binary, N:8>>),
    expand(PRK, Info, L, T1, <<Acc/binary, T1/binary>>, N + 1).

%%%_* AEAD nonce (RFC 8613 5.2) --------------------------------------------

%% @doc `CommonIV XOR (S:8 || pad(IdPiv, 7) || pad(Piv, 5))'.
%%
%% `IdPiv' is the Sender ID of whoever generated the Partial IV. A response
%% without a Partial IV reuses the request's `(IdPiv, Piv)', which is what
%% `seal_response/…' in `coap_oscore' relies on.
-spec nonce(binary(), binary(), binary()) -> binary().
nonce(CommonIV, IdPiv, Piv) when byte_size(CommonIV) =:= 13,
                                 byte_size(IdPiv) =< ?MAX_ID_BYTES,
                                 byte_size(Piv) =< 5 ->
    Mask = <<(byte_size(IdPiv)):8, (pad(IdPiv, 7))/binary, (pad(Piv, 5))/binary>>,
    xor_bin(CommonIV, Mask).

pad(Bin, Size) when byte_size(Bin) =< Size ->
    <<0:(8 * (Size - byte_size(Bin))), Bin/binary>>.

xor_bin(A, B) ->
    list_to_binary([X bxor Y || {X, Y} <- lists:zip(binary_to_list(A),
                                                    binary_to_list(B))]).

%%%_* Accessors ------------------------------------------------------------

sender_key(#{sender_key := V}) -> V.
recipient_key(#{recipient_key := V}) -> V.
common_iv(#{common_iv := V}) -> V.
local_id(#{local_id := V}) -> V.
peer_id(#{peer_id := V}) -> V.
id_context(#{id_context := V}) -> V.
master_secret(#{master_secret := V}) -> V.
master_salt(#{master_salt := V}) -> V.
replay_window(#{replay_window := V}) -> V.
name(#{name := V}) -> V.

%% @doc Short, stable digest of the parameters that decide the key schedule.
%% The replay-window file is named after it, so rotating the Master Secret
%% starts a fresh window instead of inheriting a high-water mark that would
%% reject the client's restarted sequence numbers as replays.
-spec fingerprint([binary()]) -> <<_:64>>.
fingerprint(Parts) ->
    Digest = crypto:hash(sha256, term_to_binary(Parts, [deterministic])),
    binary:part(Digest, 0, 8).

%%%_* Hex config -----------------------------------------------------------

with_hex(Fields, Map, Fun) ->
    case parse_fields(Fields, Map, #{}) of
        {ok, Parsed} -> Fun(Parsed);
        {error, _} = Error -> Error
    end.

parse_fields([], _Map, Acc) ->
    {ok, Acc};
parse_fields([{Field, required} | Rest], Map, Acc) ->
    case maps:get(Field, Map, undefined) of
        undefined -> {error, {missing, Field}};
        Value -> parse_field(Field, Value, Rest, Map, Acc)
    end;
parse_fields([{Field, optional} | Rest], Map, Acc) ->
    case maps:get(Field, Map, undefined) of
        undefined -> parse_fields(Rest, Map, Acc#{Field => <<>>});
        Value -> parse_field(Field, Value, Rest, Map, Acc)
    end.

%% Both shapes are accepted because `sys.config` naturally writes these as
%% strings (`"0102..."`) while binaries (`<<"0102...">>`) are equally valid in
%% an Erlang term file. Anything that is not hex fails the boot either way.
parse_field(Field, Value, Rest, Map, Acc) when is_list(Value) ->
    try list_to_binary(Value) of
        Bin -> parse_field(Field, Bin, Rest, Map, Acc)
    catch
        error:badarg -> {error, {bad_hex, Field}}
    end;
parse_field(Field, Value, Rest, Map, Acc) when is_binary(Value) ->
    try binary:decode_hex(Value) of
        Bin -> parse_fields(Rest, Map, Acc#{Field => Bin})
    catch
        error:badarg -> {error, {bad_hex, Field}}
    end;
parse_field(Field, _Value, _Rest, _Map, _Acc) ->
    {error, {not_a_hex_string, Field}}.
