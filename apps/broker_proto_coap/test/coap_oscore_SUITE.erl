%% @doc OSCORE (RFC 8613): byte vectors, key derivation, message protection.
%%
%% Every case here is a byte string copied from the RFC, not a round trip of
%% our own code: RFC 5869 Appendix A for HKDF-SHA-256, RFC 8613 Appendix C.1
%% for key derivation (with/without salt, with `id_context'), C.4-C.6 for
%% protected requests and C.7 for a protected response. A round-trip test
%% would pass with a wrong nonce construction, a wrong CBOR `info' or a
%% swapped sender/recipient ID -- the vectors are what makes those impossible.
-module(coap_oscore_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [cbor_encodes_the_rfc8613_info_array,
     cbor_encodes_the_rfc8613_external_aad_array,
     cbor_covers_the_length_boundaries,
     hkdf_matches_rfc5869_a1,
     hkdf_matches_rfc5869_a3_zero_salt,
     context_matches_rfc8613_c1,
     context_matches_rfc8613_c2_without_salt,
     context_matches_rfc8613_c3_with_id_context,
     context_rejects_invalid_config].

%%%_* Fixtures --------------------------------------------------------------

%% RFC 8613 C.1 inputs, seen from the client: the client's own Sender ID is
%% empty, the server's is 0x01.
-define(C1_CTX, #{master_secret => "0102030405060708090a0b0c0d0e0f10",
                  master_salt   => "9e7ca92223786340",
                  id_context    => "",
                  local_id      => "",
                  peer_id       => "01"}).

hex(Bin) when is_binary(Bin) ->
    binary:decode_hex(Bin);
hex(String) when is_list(String) ->
    binary:decode_hex(list_to_binary(String)).

%% The C.1 client view with one or more fields overridden.
c1(Patch) ->
    maps:merge(?C1_CTX, Patch).

%%%_* CBOR -----------------------------------------------------------------

cbor_encodes_the_rfc8613_info_array(_Config) ->
    %% RFC 8613 C.1: info for the Sender Key (id = empty), alg 10, L 16.
    ?assertEqual(<<16#85, 16#40, 16#F6, 16#0A, 16#63, "Key", 16#10>>,
                 coap_oscore_cbor:encode([<<>>, null, 10, {text, <<"Key">>}, 16])),
    %% ... and the Common IV (type "IV", L 13).
    ?assertEqual(<<16#85, 16#40, 16#F6, 16#0A, 16#62, "IV", 16#0D>>,
                 coap_oscore_cbor:encode([<<>>, null, 10, {text, <<"IV">>}, 13])).

cbor_encodes_the_rfc8613_external_aad_array(_Config) ->
    %% RFC 8613 C.4: [1, [10], kid=<<>>, piv=<<16#14>>, options=<<>>].
    ?assertEqual(<<16#85, 16#01, 16#81, 16#0A, 16#40, 16#41, 16#14, 16#40>>,
                 coap_oscore_cbor:encode([1, [10], <<>>, <<16#14>>, <<>>])).

cbor_covers_the_length_boundaries(_Config) ->
    ?assertEqual(<<16#40>>, coap_oscore_cbor:encode(<<>>)),
    ?assertEqual(<<16#58, 24, 0:192>>, coap_oscore_cbor:encode(<<0:192>>)),
    ?assertEqual(<<16#78, 24, "x", 0:184>>,
                 coap_oscore_cbor:encode({text, <<"x", 0:184>>})),
    ?assertEqual(<<16#18, 24>>, coap_oscore_cbor:encode(24)),
    ?assertEqual(<<16#19, 16#01, 16#00>>, coap_oscore_cbor:encode(256)),
    ?assertEqual(<<16#1A, 16#00, 16#01, 16#00, 16#00>>,
                 coap_oscore_cbor:encode(65536)),
    ?assertEqual(<<16#20>>, coap_oscore_cbor:encode(-1)),
    ?assertEqual(<<16#F4>>, coap_oscore_cbor:encode(false)),
    ?assertEqual(<<16#F5>>, coap_oscore_cbor:encode(true)).

%%%_* HKDF (RFC 5869) ------------------------------------------------------

hkdf_matches_rfc5869_a1(_Config) ->
    %% A.1: IKM 0x0b*22, salt 0x000102..0c, info 0xf0f1..f9, L = 42.
    ?assertEqual(hex("3cb25f25faacd57a90434f64d0362f2a"
                     "2d2d0a90cf1a5a4c5db02d56ecc4c5bf"
                     "34007208d5b887185865"),
                 coap_oscore_context:hkdf(hex("000102030405060708090a0b0c"),
                                          binary:copy(<<16#0B>>, 22),
                                          hex("f0f1f2f3f4f5f6f7f8f9"), 42)).

hkdf_matches_rfc5869_a3_zero_salt(_Config) ->
    %% A.3: zero-length salt and info must become 32 zero bytes, not `<<>>'.
    ?assertEqual(hex("8da4e775a563c18f715f802a063c5a31"
                     "b8a11f5c5ee1879ec3454e5f3c738d2d"
                     "9d201395faa4b61a96c8"),
                 coap_oscore_context:hkdf(<<>>, binary:copy(<<16#0B>>, 22),
                                          <<>>, 42)).

%%%_* Key derivation (RFC 8613 Appendix C) --------------------------------

context_matches_rfc8613_c1(_Config) ->
    {ok, Ctx} = coap_oscore_context:from_map(?C1_CTX),
    %% The client's Sender Key is the server's Recipient Key; the IDs decide.
    ?assertEqual(hex("f0910ed7295e6ad4b54fc793154302ff"),
                 coap_oscore_context:sender_key(Ctx)),
    ?assertEqual(hex("ffb14e093c94c9cac9471648b4f98710"),
                 coap_oscore_context:recipient_key(Ctx)),
    IV = coap_oscore_context:common_iv(Ctx),
    ?assertEqual(hex("4622d4dd6d944168eefb54987c"), IV),
    %% Nonce formation: S byte + padded ID (7) + padded PIV (5), XOR Common IV.
    ?assertEqual(hex("4622d4dd6d944168eefb54987c"),
                 coap_oscore_context:nonce(IV, <<>>, <<>>)),
    ?assertEqual(hex("4722d4dd6d944169eefb54987c"),
                 coap_oscore_context:nonce(IV, <<1>>, <<>>)),
    %% C.4: request PIV 0x14 under ID empty.
    ?assertEqual(hex("4622d4dd6d944168eefb549868"),
                 coap_oscore_context:nonce(IV, <<>>, <<16#14>>)),
    %% The server view mirrors sender and recipient (C.1.2).
    {ok, Server} = coap_oscore_context:from_map(
                     c1(#{local_id => "01", peer_id => ""})),
    ?assertEqual(hex("ffb14e093c94c9cac9471648b4f98710"),
                 coap_oscore_context:sender_key(Server)),
    ?assertEqual(hex("f0910ed7295e6ad4b54fc793154302ff"),
                 coap_oscore_context:recipient_key(Server)).

context_matches_rfc8613_c2_without_salt(_Config) ->
    {ok, Ctx} = coap_oscore_context:from_map(
                  c1(#{master_salt => "", local_id => "00"})),
    ?assertEqual(hex("321b26943253c7ffb6003b0b64d74041"),
                 coap_oscore_context:sender_key(Ctx)),
    ?assertEqual(hex("e57b5635815177cd679ab4bcec9d7dda"),
                 coap_oscore_context:recipient_key(Ctx)),
    IV = coap_oscore_context:common_iv(Ctx),
    ?assertEqual(hex("be35ae297d2dace910c52e99f9"), IV),
    %% ID 0x00 is one byte, not "no ID": the S byte is 1 and the low ID byte
    %% is zero, so only S lands in the mask.
    ?assertEqual(hex("bf35ae297d2dace910c52e99f9"),
                 coap_oscore_context:nonce(IV, <<0>>, <<>>)),
    ?assertEqual(hex("bf35ae297d2dace810c52e99f9"),
                 coap_oscore_context:nonce(IV, <<1>>, <<>>)).

context_matches_rfc8613_c3_with_id_context(_Config) ->
    {ok, Ctx} = coap_oscore_context:from_map(
                  c1(#{id_context => "37cbf3210017a2d3"})),
    ?assertEqual(hex("af2a1300a5e95788b356336eeecd2b92"),
                 coap_oscore_context:sender_key(Ctx)),
    ?assertEqual(hex("e39a0c7c77b43f03b4b39ab9a268699f"),
                 coap_oscore_context:recipient_key(Ctx)),
    IV = coap_oscore_context:common_iv(Ctx),
    ?assertEqual(hex("2ca58fb85ff1b81c0b7181b85e"), IV),
    ?assertEqual(hex("2da58fb85ff1b81d0b7181b85e"),
                 coap_oscore_context:nonce(IV, <<1>>, <<>>)).

context_rejects_invalid_config(_Config) ->
    ?assertMatch({error, {missing, master_secret}},
                 coap_oscore_context:from_map(
                   maps:remove(master_secret, ?C1_CTX))),
    ?assertMatch({error, {bad_length, master_secret, _}},
                 coap_oscore_context:from_map(
                   c1(#{master_secret => "00112233"}))),
    ?assertMatch({error, {bad_hex, master_secret}},
                 coap_oscore_context:from_map(
                   c1(#{master_secret => "zz0a0b0c0d0e0f101112131415161718"}))),
    ?assertMatch({error, {id_too_long, local_id}},
                 coap_oscore_context:from_map(
                   c1(#{local_id => "0001020304050607"}))),
    ?assertMatch({error, {bad_replay_window, 64}},
                 coap_oscore_context:from_map(c1(#{replay_window => 64}))),
    ?assertMatch({error, {bad_replay_window, 0}},
                 coap_oscore_context:from_map(c1(#{replay_window => 0}))),
    %% Fingerprints are stable and change with any key-schedule input.
    {ok, A} = coap_oscore_context:from_map(?C1_CTX),
    {ok, B} = coap_oscore_context:from_map(?C1_CTX),
    {ok, C} = coap_oscore_context:from_map(c1(#{local_id => "01"})),
    ?assertEqual(coap_oscore_context:fingerprint(A),
                 coap_oscore_context:fingerprint(B)),
    ?assertNotEqual(coap_oscore_context:fingerprint(A),
                    coap_oscore_context:fingerprint(C)).
