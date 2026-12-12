import 'dart:async';

import 'package:test/test.dart';
import 'package:mockito/mockito.dart';

import 'package:graphql/client.dart';
import 'package:gql/language.dart';

import './helpers.dart';

void main() {
  const String readSingle = r'''
    query ReadSingle() {
      single() {
        id,
        __typename,
        name
      }
    }
  ''';
  const data = {
    'single': {
      'id': '1',
      '__typename': 'Single',
      'name': 'initialQueryName',
    },
  };
  const pollDuration = Duration(milliseconds: 20);

  final queryResponseMatcher = isA<QueryResult>().having(
    (result) => result.data!['single']['name'],
    'name',
    'initialQueryName',
  );

  late MockLink link;
  late GraphQLClient client;

  group('observable query ', () {
    setUp(() {
      link = MockLink();

      client = GraphQLClient(
        cache: getTestCache(),
        link: link,
      );

      final queryResponse = Response(data: data, response: {});
      when(
        link.request(any),
      ).thenAnswer(
        (_) => Stream.fromIterable(
          [queryResponse],
        ),
      );
    });

    for (final order in [
      [1, 2],
      [2, 1],
    ]) {
      test('ignores previous variables when responses arrive in order $order',
          () async {
        final options = WatchQueryOptions(
          document: parseString(r'query Item($id: Int!) { item(id: $id) }'),
          variables: {'id': 1},
          fetchPolicy: FetchPolicy.cacheAndNetwork,
        );
        final pending = {1: Completer<Response>(), 2: Completer<Response>()};
        when(link.request(any)).thenAnswer((invocation) {
          final request = invocation.positionalArguments.first as Request;
          return pending[request.variables['id']]!.future.asStream();
        });
        for (final id in pending.keys) {
          client.cache.writeQuery(
            options.copyWithVariables({'id': id}).asRequest,
            data: {'item': 'cached $id'},
          );
        }

        // A separate watcher still needs updates for the original variables.
        final original = client.watchQuery(options);
        original.fetchResults(fetchPolicy: FetchPolicy.cacheOnly);
        final update = original.stream.firstWhere(
          (result) => result.data?['item'] == 'network 1',
        );
        final observable = client.watchQuery(options);
        final items = observable.stream.map((r) => r.data?['item']).toList();
        final first = observable.fetchResults();
        observable.variables = {'id': 2};
        final second = observable.fetchResults();

        for (final id in order) {
          pending[id]!.complete(
            Response(data: {'item': 'network $id'}, response: {}),
          );
          await (id == 1 ? first : second).networkResult;
        }
        await observable.close();

        await update;
        await original.close();
        expect(await items, ['cached 1', 'cached 2', 'network 2']);
        expect(observable.latestResult!.data!['item'], 'network 2');
      });
    }

    test('a change of variables does not leave an old fetch pending', () async {
      final observable = client.watchQuery(
        WatchQueryOptions(
          document: parseString(
            r'query Read($id: Int!) { single(id: $id) { id __typename name } }',
          ),
          variables: {'id': 1},
          fetchPolicy: FetchPolicy.networkOnly,
        ),
      );
      final first = observable.fetchResults();
      observable.variables = {'id': 2};
      await first.networkResult;
      expect(observable.isRefetchSafe, isTrue);
      await observable.close();
    });

    test('can start poller', () async {
      final observable = client.watchQuery(
        WatchQueryOptions(
          document: parseString(readSingle),
        ),
      );
      expect(
        observable.stream,
        emitsInOrder(
          [queryResponseMatcher, queryResponseMatcher, emitsDone],
        ),
      );
      observable.startPolling(pollDuration);
      await Future<void>.delayed(pollDuration * 2.1);
      observable.close();
    }, timeout: Timeout(Duration(seconds: 1)));
    test('can stop poller', () async {
      final observable = client.watchQuery(
        WatchQueryOptions(
          document: parseString(readSingle),
        ),
      );
      expect(
        observable.stream,
        neverEmits(
          isA<QueryResult>().having(
            (result) => result.data!['single']['name'],
            'name',
            'initialQueryName',
          ),
        ),
      );
      observable.startPolling(pollDuration);
      observable.stopPolling();
      await Future<void>.delayed(pollDuration * 2.1);
      observable.close();
    }, timeout: Timeout(Duration(seconds: 1)));
    test('can deduplicate startPolling calls with the same duration', () async {
      final observable = client.watchQuery(
        WatchQueryOptions(
          document: parseString(readSingle),
        ),
      );
      expect(
        observable.stream,
        emitsInOrder(
          [queryResponseMatcher, queryResponseMatcher, emitsDone],
        ),
      );
      observable.startPolling(pollDuration);
      observable.startPolling(pollDuration);
      observable.startPolling(pollDuration);
      await Future<void>.delayed(pollDuration * 2.1);
      observable.close();
    }, timeout: Timeout(Duration(seconds: 1)));
    test('can deduplicate startPolling calls with different durations',
        () async {
      final observable = client.watchQuery(
        WatchQueryOptions(
          document: parseString(readSingle),
        ),
      );
      expect(
        observable.stream,
        emitsInOrder(
          [
            queryResponseMatcher,
            queryResponseMatcher,
            queryResponseMatcher,
            emitsDone
          ],
        ),
      );
      observable.startPolling(Duration(milliseconds: 10));
      observable.startPolling(Duration(milliseconds: 20));
      observable.startPolling(Duration(milliseconds: 30));
      observable.startPolling(pollDuration);
      await Future<void>.delayed(pollDuration * 3.1);
      observable.close();
    }, timeout: Timeout(Duration(seconds: 1)));
    test('can stop pollers in quick succession', () async {
      final observable = client.watchQuery(
        WatchQueryOptions(
          document: parseString(readSingle),
        ),
      );
      expect(
        observable.stream,
        emitsInOrder(
          [
            queryResponseMatcher,
            queryResponseMatcher,
            queryResponseMatcher,
            emitsDone
          ],
        ),
      );
      observable.startPolling(pollDuration);
      observable.stopPolling();
      observable.startPolling(pollDuration);
      observable.stopPolling();
      observable.startPolling(pollDuration);
      await Future<void>.delayed(pollDuration * 3.1);
      observable.close();
    }, timeout: Timeout(Duration(seconds: 1)));
  });
}
