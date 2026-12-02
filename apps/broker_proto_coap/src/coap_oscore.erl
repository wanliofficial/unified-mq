%% @doc OSCORE message protection (RFC 8613): the OSCORE option, the AAD, and
%% AEAD seal/open. Pure: no process, no IO, no clock.
%%
%% The server **never owns a Sender Sequence Number**. A response carries an
%% empty OSCORE option and reuses the request's `(kid, Partial IV)' for both
%% the AAD and the nonce (§5.2, §8.3; Appendix C.7 is this exact shape). That is
%% why there is no counter here to persist and no restart path that could roll
%% one back: the only durable OSCORE state in the broker is the *receive* replay
%% window, owned by `coap_oscore_store'.
%%
%% `seal/2' exists for the request direction (a test client, and the real-client
%% harness): it takes the Partial IV from the context map, so the caller decides
%% the sequence number and this module never invents one.
-module(coap_oscore).

-export([parse_option/1, option_value/1,
         unprotect/3, seal/2, seal_response/4,
         split_options/1, external_aad/3]).

-define(ALG_AEAD, 10).
-define(TAG_BYTES, 8).
-define(MAX_PIV_BYTES, 5).       %% RFC 8613 7.2.1: Sender Sequence Number < 2^40

%%%_* OSCORE option (RFC 8613 6.1) -----------------------------------------

%% @doc Decode the option value into its three parameters. An empty value is an
%% error here: it is only legal on a response (no Partial IV), and this server
%% never parses responses.
-spec parse_option(binary()) ->
          {ok, #{piv := binary(), kid := binary(), kid_context := binary()}}
        | {error, term()}.
parse_option(<<>>) ->
    {error, empty_oscore_option};
parse_option(<<Flags:8, Rest/binary>>) ->
    Length = Flags band 7,
    HasKid = (Flags band 8) =/= 0,
    HasContext = (Flags band 16) =/= 0,
    case Length of
        6 -> {error, reserved_piv_length};
        7 -> {error, reserved_piv_length};
        _ ->
            case take(Rest, Length) of
                {ok, Piv, Rest1} ->
                    case canonical_piv(Piv) of
                        true -> parse_context(Rest1, HasContext, HasKid, Piv);
                        false -> {error, non_canonical_piv}
                    end;
                error ->
                    {error, truncated_piv}
            end
    end.

%% RFC 8613 5: leading zero bytes are removed from the Partial IV; only the
%% value 0 is encoded as 0x00. A longer encoding with a leading zero would let
%% one sequence number have two wire forms, i.e. one nonce with two tags.
canonical_piv(<<>>) -> false;
canonical_piv(<<0>>) -> true;
canonical_piv(<<0, _/binary>>) -> false;
canonical_piv(Piv) -> byte_size(Piv) =< ?MAX_PIV_BYTES.

parse_context(Rest, false, HasKid, Piv) ->
    parse_kid(Rest, HasKid, Piv, <<>>);
parse_context(<<S:8, Rest/binary>>, true, HasKid, Piv) ->
    case take(Rest, S) of
        {ok, IdContext, Rest1} -> parse_kid(Rest1, HasKid, Piv, IdContext);
        error -> {error, truncated_kid_context}
    end;
parse_context(<<>>, true, _HasKid, _Piv) ->
    {error, truncated_kid_context}.

parse_kid(Rest, true, Piv, IdContext) ->
    {ok, #{piv => Piv, kid => Rest, kid_context => IdContext}};
parse_kid(<<>>, false, Piv, IdContext) ->
    {ok, #{piv => Piv, kid => <<>>, kid_context => IdContext}};
parse_kid(_Rest, false, _Piv, _IdContext) ->
    {error, trailing_oscore_option_bytes}.

%% @doc Encode the option value. `kid => absent' means "no kid flag" (responses
%% and group OSCORE); a binary -- even `<<>>' -- sets the flag, which is how a
%% request with an empty Sender ID is distinguished from one without a kid.
-spec option_value(#{piv := binary(), kid := binary() | absent,
                     kid_context := binary()}) -> binary().
option_value(#{piv := Piv, kid_context := IdContext} = Params) ->
    Kid = maps:get(kid, Params, absent),
    Flags = (context_bit(IdContext) bor kid_bit(Kid) bor byte_size(Piv)),
    case Flags of
        0 ->
            %% All-zero flags with no parameters: the RFC's own C.7 encoding is
            %% an empty option value, not a single 0x00 byte.
            <<>>;
        _ ->
            <<Flags:8, Piv/binary, (context_bytes(IdContext))/binary,
              (kid_bytes(Kid))/binary>>
    end.

context_bit(<<>>) -> 0;
context_bit(_) -> 16.

kid_bit(absent) -> 0;
kid_bit(_) -> 8.

context_bytes(<<>>) -> <<>>;
context_bytes(IdContext) -> <<(byte_size(IdContext)):8, IdContext/binary>>.

kid_bytes(absent) -> <<>>;
kid_bytes(Kid) -> Kid.

take(Bin, N) when byte_size(Bin) >= N ->
    <<Head:N/binary, Rest/binary>> = Bin,
    {ok, Head, Rest};
take(_Bin, _N) ->
    error.

%%%_* Request direction ----------------------------------------------------

%% @doc Verify and decrypt a request. `Outer' is the decoded CoAP message; only
%% its payload (the ciphertext) is used here, because the listener keeps
%% Type/MID/Token and validates the Outer options. Returns the Inner message:
%% Code, Class E options and payload.
-spec unprotect(map(), #{piv := binary(), kid := binary(),
                         kid_context := binary()}, map()) ->
          {ok, #{code := term(), options := list(), payload := binary()}}
        | {error, term()}.
unprotect(#{payload := Ciphertext}, #{piv := Piv, kid := Kid}, Context) ->
    Nonce = coap_oscore_context:nonce(coap_oscore_context:common_iv(Context),
                                      Kid, Piv),
    Aad = external_aad(Kid, Piv, <<>>),
    case open(Context, Nonce, Ciphertext, Aad) of
        {ok, Plaintext} -> decode_inner(Plaintext);
        {error, _} = Error -> Error
    end.

decode_inner(Plaintext) ->
    case coap_codec:decode_inner(Plaintext) of
        {ok, #{code := Code, options := Options, payload := Payload}} ->
            case lists:keymember(oscore, 1, Options) of
                true ->
                    %% RFC 8613 8.2 step 1: Class E options in the outer message
                    %% are discarded, so an *inner* OSCORE option is nonsense.
                    {error, inner_oscore_option};
                false ->
                    {ok, #{code => Code, options => Options, payload => Payload}}
            end;
        {error, Reason} ->
            {error, {bad_inner, Reason}}
    end.

%% @doc Protect a request. `Context' must carry `piv' (the caller owns the
%% sequence number) and the client-side `local_id' / `id_context'.
-spec seal(map(), map()) -> map().
seal(Msg, Context) ->
    Piv = maps:get(piv, Context),
    Kid = coap_oscore_context:local_id(Context),
    IdContext = coap_oscore_context:id_context(Context),
    {Outer, Inner} = split_options(maps:get(options, Msg, [])),
    Plaintext = coap_codec:encode_inner(maps:get(code, Msg), Inner,
                                        maps:get(payload, Msg, <<>>)),
    Nonce = coap_oscore_context:nonce(coap_oscore_context:common_iv(Context),
                                      Kid, Piv),
    Ciphertext = seal_bytes(coap_oscore_context:sender_key(Context), Nonce,
                            Plaintext, external_aad(Kid, Piv, <<>>)),
    Option = option_value(#{piv => Piv, kid => Kid, kid_context => IdContext}),
    Msg#{code => {method, post},
         options => Outer ++ [{oscore, Option}],
         payload => Ciphertext}.

%%%_* Response direction ---------------------------------------------------

%% @doc Protect a response to a verified request. `Skeleton' supplies Type,
%% Message ID and Token (the Outer header is unprotected); `Request' is the
%% verified request's params (`kid' + `piv'), which the AAD and the nonce must
%% bind to (RFC 8613 7.1). The Outer Code is always 2.04 (4.2) and the OSCORE
%% option is empty, so the server never consumes a sequence number.
-spec seal_response(map(), map(), map(), #{piv := binary(), kid := binary()}) -> map().
seal_response(Skeleton, Reply, Context, #{piv := Piv, kid := Kid}) ->
    Inner = inner_options(maps:get(options, Reply, [])),
    Plaintext = coap_codec:encode_inner(maps:get(code, Reply), Inner,
                                        maps:get(payload, Reply, <<>>)),
    Nonce = coap_oscore_context:nonce(coap_oscore_context:common_iv(Context),
                                      Kid, Piv),
    Ciphertext = seal_bytes(coap_oscore_context:sender_key(Context), Nonce,
                            Plaintext, external_aad(Kid, Piv, <<>>)),
    Skeleton#{code => {response, 2, 4},
              options => [{oscore, <<>>}],
              payload => Ciphertext}.

%%%_* Option split ---------------------------------------------------------

%% @doc Which options stay Outer (Class U) and which go into the plaintext
%% (Class E). RFC 8613 Figure 5: only Uri-Host/Uri-Port are outer for the
%% messages this server sends or receives (Proxies are a non-goal, and the
%% OSCORE option itself is always Outer).
-spec split_options([{term(), term()}]) -> {list(), list()}.
split_options(Options) ->
    lists:partition(fun({Name, _}) -> is_outer(Name) end, Options).

inner_options(Options) ->
    [Option || {Name, _} = Option <- Options, not is_outer(Name)].

is_outer(uri_host) -> true;
is_outer(uri_port) -> true;
is_outer(oscore) -> true;
is_outer(proxy_uri) -> true;
is_outer(proxy_scheme) -> true;
is_outer(_) -> false.

%%%_* AAD (RFC 8613 5.4) ---------------------------------------------------

%% @doc `external_aad = bstr .cbor aad_array', wrapped in the COSE
%% `Encrypt_structure' `["Encrypt0", protected, external_aad]'. The `options'
%% field carries Class I options only, and this spec defines none, so it is
%% always the empty byte string.
-spec external_aad(binary(), binary(), binary()) -> binary().
external_aad(Kid, Piv, ClassI) ->
    AadArray = coap_oscore_cbor:encode([1, [?ALG_AEAD], Kid, Piv, ClassI]),
    coap_oscore_cbor:encode([{text, <<"Encrypt0">>}, <<>>, AadArray]).

%%%_* AEAD ----------------------------------------------------------------

seal_bytes(Key, Nonce, Plaintext, Aad) ->
    {Ciphertext, Tag} = crypto:crypto_one_time_aead(aes_128_ccm, Key, Nonce,
                                                    Plaintext, Aad, ?TAG_BYTES,
                                                    true),
    <<Ciphertext/binary, Tag/binary>>.

open(_Context, _Nonce, Ciphertext, _Aad) when byte_size(Ciphertext) =< ?TAG_BYTES ->
    {error, no_ciphertext};
open(Context, Nonce, Ciphertext, Aad) ->
    Size = byte_size(Ciphertext) - ?TAG_BYTES,
    <<Ct:Size/binary, Tag:?TAG_BYTES/binary>> = Ciphertext,
    case crypto:crypto_one_time_aead(aes_128_ccm,
                                     coap_oscore_context:recipient_key(Context),
                                     Nonce, Ct, Aad, Tag, false) of
        Plaintext when is_binary(Plaintext) -> {ok, Plaintext};
        error -> {error, bad_tag}
    end.
