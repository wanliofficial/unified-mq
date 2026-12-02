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
     context_rejects_invalid_config,
     option_value_layout,
     protect_matches_rfc8613_c4,
     protect_matches_rfc8613_c5_with_one_byte_id,
     protect_matches_rfc8613_c6_with_kid_context,
     unprotect_reads_rfc8613_c4,
     protect_matches_rfc8613_c7_response,
     rejects_a_tampered_tag,
     rejects_piv_length_6_and_7,
     rejects_non_canonical_piv,
     response_with_server_piv_is_out_of_scope].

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

%%%_* OSCORE option value --------------------------------------------------

option_value_layout(_Config) ->
    %% C.4: an empty Sender ID still sets the kid flag, so the value is
    %% <<flags=9, PIV>>.
    ?assertEqual(<<16#09, 16#14>>,
                 coap_oscore:option_value(#{piv => <<16#14>>, kid => <<>>,
                                            kid_context => <<>>})),
    %% C.5: Sender ID 0x00 is one byte, so the kid byte is on the wire.
    ?assertEqual(<<16#09, 16#14, 16#00>>,
                 coap_oscore:option_value(#{piv => <<16#14>>, kid => <<0>>,
                                            kid_context => <<>>})),
    %% C.6: kid context adds the h flag and a length byte.
    ?assertEqual(hex("19140837cbf3210017a2d3"),
                 coap_oscore:option_value(
                   #{piv => <<16#14>>, kid => <<>>,
                     kid_context => hex("37cbf3210017a2d3")})),
    %% C.7: a response has neither kid nor PIV, encoded as a zero-length value
    %% -- not as a single 0x00 byte.
    ?assertEqual(<<>>,
                 coap_oscore:option_value(#{piv => <<>>, kid => absent,
                                            kid_context => <<>>})),
    ?assertEqual({ok, #{piv => <<16#14>>, kid => <<>>, kid_context => <<>>}},
                 coap_oscore:parse_option(<<16#09, 16#14>>)).

%%%_* Protected requests (RFC 8613 C.4-C.6) --------------------------------

%% Every case below seals the appendix's *unprotected* request and asserts the
%% appendix's *protected* bytes, so a wrong AAD, nonce, key direction, option
%% layout or Outer Code all fail here.
protect_matches_rfc8613_c4(_Config) ->
    {ok, Client} = coap_oscore_context:from_map(?C1_CTX),
    Inner = #{type => con, code => {method, get}, id => 16#5D1F,
              token => hex("00003974"),
              options => [{uri_host, <<"localhost">>}, {uri_path, <<"tv1">>}],
              payload => <<>>},
    Protected = coap_oscore:seal(Inner, Client#{piv => <<16#14>>}),
    %% Outer Code 0.02 (POST), OSCORE option 0x0914, ciphertext 13 bytes.
    ?assertEqual({method, post}, maps:get(code, Protected)),
    ?assertEqual(hex("0914"), coap_codec:option(oscore, Protected)),
    ?assertEqual(hex("612f1092f1776f1c1668b3825e"),
                 maps:get(payload, Protected)),
    ?assertEqual(hex("44025d1f00003974396c6f63616c686f7374620914"
                     "ff612f1092f1776f1c1668b3825e"),
                 coap_codec:encode(Protected)).

protect_matches_rfc8613_c5_with_one_byte_id(_Config) ->
    %% C.2 context: no Master Salt, Sender ID 0x00 (not empty), sequence 20.
    {ok, Client} = coap_oscore_context:from_map(
                     c1(#{master_salt => "", local_id => "00"})),
    Inner = #{type => con, code => {method, get}, id => 16#71C3,
              token => hex("0000b932"),
              options => [{uri_host, <<"localhost">>}, {uri_path, <<"tv1">>}],
              payload => <<>>},
    Protected = coap_oscore:seal(Inner, Client#{piv => <<16#14>>}),
    ?assertEqual(hex("091400"), coap_codec:option(oscore, Protected)),
    ?assertEqual(hex("440271c30000b932396c6f63616c686f737463091400"
                     "ff4ed339a5a379b0b8bc731fffb0"),
                 coap_codec:encode(Protected)).

protect_matches_rfc8613_c6_with_kid_context(_Config) ->
    %% C.3 context: ID Context must travel in the option and bind the keys.
    {ok, Client} = coap_oscore_context:from_map(
                     c1(#{id_context => "37cbf3210017a2d3"})),
    Inner = #{type => con, code => {method, get}, id => 16#2F8E,
              token => hex("ef9bbf7a"),
              options => [{uri_host, <<"localhost">>}, {uri_path, <<"tv1">>}],
              payload => <<>>},
    Protected = coap_oscore:seal(Inner, Client#{piv => <<16#14>>}),
    ?assertEqual(hex("19140837cbf3210017a2d3"),
                 coap_codec:option(oscore, Protected)),
    ?assertEqual(hex("44022f8eef9bbf7a396c6f63616c686f73746b"
                     "19140837cbf3210017a2d3"
                     "ff72cd7273fd331ac45cffbe55c3"),
                 coap_codec:encode(Protected)).

%%%_* Opening a protected request (C.4) -----------------------------------

unprotect_reads_rfc8613_c4(_Config) ->
    %% The broker sees the same context from the other side: its own Sender ID
    %% is 0x01, the device's is empty. The Recipient Key must be the client's
    %% Sender Key, or the tag fails.
    {ok, Server} = coap_oscore_context:from_map(
                     c1(#{local_id => "01", peer_id => ""})),
    {ok, Outer} = coap_codec:decode(
                    hex("44025d1f00003974396c6f63616c686f7374620914"
                        "ff612f1092f1776f1c1668b3825e")),
    {ok, Params} = coap_oscore:parse_option(coap_codec:option(oscore, Outer)),
    ?assertEqual(#{piv => <<16#14>>, kid => <<>>, kid_context => <<>>}, Params),
    ?assertEqual({ok, #{code => {method, get},
                        options => [{uri_path, <<"tv1">>}],
                        payload => <<>>}},
                 coap_oscore:unprotect(Outer, Params, Server)).

%%%_* Protected response (C.7) --------------------------------------------

protect_matches_rfc8613_c7_response(_Config) ->
    {ok, Server} = coap_oscore_context:from_map(
                     c1(#{local_id => "01", peer_id => ""})),
    Skeleton = #{type => ack, id => 16#5D1F, token => hex("00003974")},
    Reply = #{code => {response, 2, 5}, options => [],
              payload => <<"Hello World!">>},
    Protected = coap_oscore:seal_response(Skeleton, Reply, Server,
                                          #{kid => <<>>, piv => <<16#14>>}),
    %% Outer Code 2.04 (0x44), empty OSCORE option, 22-byte ciphertext.
    ?assertEqual({response, 2, 4}, maps:get(code, Protected)),
    ?assertEqual(<<>>, coap_codec:option(oscore, Protected)),
    ?assertEqual(hex("dbaad1e9a7e7b2a813d3c31524378303cdafae119106"),
                 maps:get(payload, Protected)),
    %% The RFC's Inner plaintext is Code 2.05 + payload; 0x45 is *Inner*, which
    %% is why the protected message's outer byte is 0x44 and the unprotected
    %% one is 0x45. RFC 8613 4.2 and Appendix C.7 agree.
    ?assertEqual(hex("45ff48656c6c6f20576f726c6421"),
                 coap_codec:encode_inner({response, 2, 5}, [],
                                         <<"Hello World!">>)),
    ?assertEqual(hex("64445d1f0000397490ffdbaad1e9a7e7b2a813d3c31524378303"
                     "cdafae119106"),
                 coap_codec:encode(Protected)).

%%%_* Rejections -----------------------------------------------------------

rejects_a_tampered_tag(_Config) ->
    {ok, Server} = coap_oscore_context:from_map(
                     c1(#{local_id => "01", peer_id => ""})),
    {ok, Outer} = coap_codec:decode(
                    hex("44025d1f00003974396c6f63616c686f7374620914"
                        "ff612f1092f1776f1c1668b3825e")),
    {ok, Params} = coap_oscore:parse_option(coap_codec:option(oscore, Outer)),
    Payload = maps:get(payload, Outer),
    <<Head:(byte_size(Payload) - 1)/binary, Last:8>> = Payload,
    Tampered = Outer#{payload => <<Head/binary, (Last bxor 1):8>>},
    ?assertEqual({error, bad_tag},
                 coap_oscore:unprotect(Tampered, Params, Server)),
    %% A message with no ciphertext cannot be a protected request.
    ?assertEqual({error, no_ciphertext},
                 coap_oscore:unprotect(Outer#{payload => <<>>}, Params, Server)).

rejects_piv_length_6_and_7(_Config) ->
    %% 6 and 7 are reserved Partial IV lengths (RFC 8613 6.1): the option is
    %% malformed, which is a 4.02 -- not a decrypt failure.
    ?assertEqual({error, reserved_piv_length},
                 coap_oscore:parse_option(<<16#06>>)),
    ?assertEqual({error, reserved_piv_length},
                 coap_oscore:parse_option(<<16#07>>)),
    ?assertEqual({error, truncated_piv},
                 coap_oscore:parse_option(<<16#02, 16#14>>)),
    ?assertEqual({error, truncated_kid_context},
                 coap_oscore:parse_option(<<16#11, 16#14, 16#08>>)),
    ?assertEqual({error, empty_oscore_option},
                 coap_oscore:parse_option(<<>>)).

rejects_non_canonical_piv(_Config) ->
    %% RFC 8613 5 strips leading zero bytes, so 0x0014 must not be accepted as
    %% a second wire form of sequence number 20 -- one sequence number, one
    %% nonce, one tag.
    ?assertEqual({error, non_canonical_piv},
                 coap_oscore:parse_option(<<16#02, 16#00, 16#14>>)),
    %% A zero-length PIV is only legal as the empty *response* option, which
    %% this server never parses; a request without a PIV is malformed.
    ?assertEqual({error, non_canonical_piv},
                 coap_oscore:parse_option(<<16#00>>)),
    %% The full 5-byte form is the maximum a peer can send.
    ?assertEqual({ok, #{piv => <<1, 2, 3, 4, 5>>, kid => <<>>,
                        kid_context => <<>>}},
                 coap_oscore:parse_option(<<16#05, 1, 2, 3, 4, 5>>)).

%%%_* C.8 is out of scope (spec D3) ---------------------------------------

response_with_server_piv_is_out_of_scope(_Config) ->
    %% C.8 has the *server* generate a Partial IV (0x00) and put it in the
    %% response. This broker never owns a sender sequence number (spec D3), so
    %% its responses always carry the empty option. The parser still knows the
    %% shape, and the wire difference is one option byte plus one PIV byte.
    ?assertEqual({ok, #{piv => <<0>>, kid => <<>>, kid_context => <<>>}},
                 coap_oscore:parse_option(hex("0100"))),
    {ok, Server} = coap_oscore_context:from_map(
                     c1(#{local_id => "01", peer_id => ""})),
    Protected = coap_oscore:seal_response(
                  #{type => ack, id => 16#5D1F, token => hex("00003974")},
                  #{code => {response, 2, 5}, options => [],
                    payload => <<"Hello World!">>},
                  Server, #{kid => <<>>, piv => <<16#14>>}),
    ?assertEqual(<<>>, coap_codec:option(oscore, Protected)),
    %% 32 bytes against C.8's 34: no PIV flag, no PIV, no extra option byte.
    ?assertEqual(32, byte_size(coap_codec:encode(Protected))).
