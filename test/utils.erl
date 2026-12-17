%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright © 2022-2026 Broadcom. All Rights Reserved. The term "Broadcom"
%% refers to Broadcom Inc. and/or its subsidiaries.
%%

-module(utils).

-include_lib("eunit/include/eunit.hrl").

%% These tests build improper lists on purpose.
-dialyzer({no_improper_lists,
           [repeated_sub_binaries_share_copy_test/0,
            copy_sub_binaries_in_list_test/0]}).

sleep_with_no_timeout_test() ->
    Sleep = 50,
    Timeout = infinity,
    T0 = erlang:monotonic_time(),
    ?assertEqual(Timeout, khepri_utils:sleep(Sleep, Timeout)),
    T1 = erlang:monotonic_time(),
    TDiff = erlang:convert_time_unit(T1 - T0, native, millisecond),
    ?assert(TDiff >= Sleep).

sleep_with_zero_timeout_test() ->
    Sleep = 50,
    Timeout = 0,
    T0 = erlang:monotonic_time(),
    NewTimeout = khepri_utils:sleep(Sleep, Timeout),
    ?assertEqual(0, NewTimeout),
    T1 = erlang:monotonic_time(),
    TDiff = erlang:convert_time_unit(T1 - T0, native, millisecond),
    ?assert(TDiff =< Sleep),
    ?assert(TDiff >= Timeout).

sleep_with_low_timeout_test() ->
    Sleep = 50,
    Timeout = 10,
    T0 = erlang:monotonic_time(),
    NewTimeout = khepri_utils:sleep(Sleep, Timeout),
    ?assertEqual(0, NewTimeout),
    T1 = erlang:monotonic_time(),
    TDiff = erlang:convert_time_unit(T1 - T0, native, millisecond),
    ?assert(TDiff =< Sleep),
    ?assert(TDiff >= Timeout).

sleep_with_high_timeout_test() ->
    Sleep = 50,
    Timeout = 1000,
    T0 = erlang:monotonic_time(),
    NewTimeout = khepri_utils:sleep(Sleep, Timeout),
    ?assert(NewTimeout =< Timeout - Sleep),
    T1 = erlang:monotonic_time(),
    TDiff = erlang:convert_time_unit(T1 - T0, native, millisecond),
    ?assert(TDiff >= Sleep).

timeout_window_with_no_timeout_test() ->
    Sleep = 50,
    Timeout = infinity,
    Window = khepri_utils:start_timeout_window(Timeout),
    timer:sleep(Sleep),
    NewTimeout = khepri_utils:end_timeout_window(Timeout, Window),
    ?assertEqual(Timeout, NewTimeout).

timeout_window_with_low_timeout_test() ->
    Sleep = 50,
    Timeout = 10,
    Window = khepri_utils:start_timeout_window(Timeout),
    timer:sleep(Sleep),
    NewTimeout = khepri_utils:end_timeout_window(Timeout, Window),
    ?assertEqual(0, NewTimeout).

timeout_window_with_high_timeout_test() ->
    Sleep = 50,
    Timeout = 1000,
    Window = khepri_utils:start_timeout_window(Timeout),
    timer:sleep(Sleep),
    NewTimeout = khepri_utils:end_timeout_window(Timeout, Window),
    ?assert(NewTimeout =< Timeout - Sleep).

copy_sub_binaries_in_large_tuple_test() ->
    Parent = << <<I:32>> || I <- lists:seq(1, 16000) >>,
    Slices = [binary:part(Parent, I, 80) || I <- lists:seq(1, 16000)],
    Tuple = list_to_tuple([first | Slices] ++ [last]),
    Result = khepri_utils:copy_sub_binaries(Tuple),
    ?assertEqual(Tuple, Result),
    ?assert(lists:all(
              fun(Bin) -> binary:referenced_byte_size(Bin) =:= 80 end,
              [Bin || Bin <- tuple_to_list(Result), is_binary(Bin)])),
    ?assert(erts_debug:same(Result, khepri_utils:copy_sub_binaries(Result))).

repeated_sub_binaries_share_copy_test() ->
    Size = 1024 * 1024,
    Parent = binary:copy(<<"a">>, Size + 1),
    Slice = binary:part(Parent, 0, Size),
    Term = {lists:duplicate(16, Slice), #{Slice => [head | Slice]}},
    {List, Map} = Result = khepri_utils:copy_sub_binaries(Term),
    ?assertEqual(Term, Result),
    [{Key, [head | Tail]}] = maps:to_list(Map),
    ?assertEqual(Size, binary:referenced_byte_size(Key)),
    ?assert(lists:all(
              fun(Bin) -> erts_debug:same(Key, Bin) end, [Tail | List])).

copy_sub_binaries_in_list_test() ->
    Parent = binary:copy(<<"a">>, 65536),
    Slice = binary:part(Parent, 0, 80),
    Suffix = lists:seq(1, 100000),
    ?assert(erts_debug:same(Suffix, khepri_utils:copy_sub_binaries(Suffix))),
    List = [a, b, Slice, c, d, Slice | Suffix],
    [a, b, Copy1, c, d, Copy2 | Rest] = khepri_utils:copy_sub_binaries(List),
    ?assertEqual(80, binary:referenced_byte_size(Copy1)),
    ?assert(erts_debug:same(Copy1, Copy2)),
    ?assert(erts_debug:same(Suffix, Rest)),
    Improper = [a, b, Slice, c, d | Slice],
    [a, b, Copy3, c, d | Tail] = khepri_utils:copy_sub_binaries(Improper),
    ?assertEqual(80, binary:referenced_byte_size(Tail)),
    ?assert(erts_debug:same(Copy3, Tail)).
