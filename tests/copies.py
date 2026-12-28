import json
import time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from uuid import uuid4

import psycopg2

from scoped import VectorProxy


def qdrant(operation, method='POST', **fields):
    connection = HTTPConnection('qdrant', 6333, timeout=15)
    try:
        connection.request(method, '/collections/storage_chunks/points' + operation,
                           json.dumps(fields), {'Content-Type': 'application/json'})
        response = connection.getresponse()
        assert response.status == 200
        return json.loads(response.read())['result']
    finally:
        connection.close()


def points(file):
    return qdrant('/scroll', filter={'must': [{'key': 'file', 'match': {'value': file}}]},
                   with_payload=True, with_vector=True, limit=64)['points']


def generation(db, file):
    with db, db.cursor() as cur:
        cur.execute('SELECT index_version, c.id, content FROM nodes n JOIN file_chunks c '
                    'ON n.id=c.file_id AND n.index_version=c.version '
                    "WHERE n.id=%s AND n.index_status='ready'", (file,))
        rows = cur.fetchall()
    actual = points(file)
    assert rows and len(actual) == len(rows)
    version = rows[0][0]
    assert all(p['payload']['file'] == file and p['payload']['version'] == version for p in actual)
    assert {p['id'] for p in actual} == {row[1] for row in rows}
    return version, {p['id'] for p in actual}, {p['id']: p['vector'] for p in actual}, rows


def assert_cloned(db, source, copy):
    old, old_ids, old_vectors, before = generation(db, source)
    new, new_ids, new_vectors, after = generation(db, copy)
    assert old != new and old_ids.isdisjoint(new_ids)
    assert sorted(row[2] for row in before) == sorted(row[2] for row in after)
    for _, point, text in before:
        assert any(text == body and all(abs(a - b) < 1e-5 for a, b in
                                       zip(old_vectors[point], new_vectors[dest], strict=True))
                   for _, dest, body in after)


def wait_cleanup(db, file, version, *, late=False):
    deadline = time.monotonic() + 40
    with db, db.cursor() as cur:
        while True:
            cur.execute('SELECT first_pass FROM copy_vector_cleanup WHERE file_id=%s AND version=%s',
                        (file, version))
            row = cur.fetchone()
            if row == ((False,) if late else None):
                break
            assert time.monotonic() < deadline, 'staged generation not cleaned up'
            time.sleep(0.1)
        cur.execute('SELECT EXISTS(SELECT FROM copy_chunks WHERE dest_id=%s) OR '
                    'EXISTS(SELECT FROM copy_items WHERE dest_id=%s)', (file, file))
        assert not cur.fetchone()[0]
    assert not any(p['payload']['version'] == version for p in points(file))


def check_copies(owner, reader, grantee, chunk, wait_ready=None):
    def folder(client, name, parent=None):
        return client.post('/folders', 201, name=name, parent_id=parent)['id']

    def upload(parent, name, data):
        item = owner.post('/files', 201, name=name, parent_id=parent, size=len(data))['id']
        if data:
            chunk(owner, f'/files/{item}/content', 0, data)
        return item

    def submit(*ids, parent=None, **options):
        return reader.post('/copies', 202, node_ids=ids, parent_id=parent,
                           request_id=str(uuid4()), **options)

    def wait(job, status='completed'):
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            result = reader.get('/copies/' + job['id'])
            if result['status'] not in ('running', 'queued'):
                assert result['status'] == status, result
                assert bool(result['root_ids']) == (status == 'completed')
                assert bool(result['error_code']) == (status == 'failed')
                return result
            time.sleep(0.05)
        raise TimeoutError('copy job did not finish')

    def contents(client, item):
        return client.request('GET', f'/files/{item}/content')[1]

    def children(parent):
        return {n['name']: n for n in reader.get('/nodes?parent_id=' + parent)}

    def check_copy_metadata(node, total):
        assert node == reader.get('/nodes/' + node['id'])
        assert node['owner_id'] == grantee['user_id']
        assert node['owner_username'] == grantee['username']
        assert node['folder_size_bytes'] == total
        assert (node['size'] is None) == (total is not None)

    root = folder(owner, 'bundle')
    nested = folder(owner, 'level', root)
    folder(owner, 'empty', nested)
    upload(nested, 'zero', b'')
    data = bytes(range(256)) * 16385
    file = upload(nested, 'sample.txt', data)
    partial = owner.post('/files', 201, name='partial', size=2, parent_id=root)['id']
    chunk(owner, f'/files/{partial}/content', 0, b'x')
    target = folder(reader, 'copies')
    folder(reader, 'bundle', target)
    owner.post(f'/nodes/{root}/shares', username=grantee['username'])
    owner.post(f'/nodes/{file}/links', 201)
    request = dict(request_id=str(uuid4()), node_ids=[root, nested, file], parent_id=target)
    for patch, code in [({'node_ids': [partial]}, 404), ({'node_ids': [file, target]}, 404),
                        ({'parent_id': root}, 404), ({'node_ids': [file, file]}, 400),
                        ({'node_ids': []}, 400), ({'node_ids': [str(uuid4()) for _ in range(101)]}, 400),
                        ({'extra': True}, 422)]:
        reader.request('POST', '/copies', {**request, **patch}, status=code)
    for invalid in (None, 0, 1, 'false', [], {}):
        reader.request('POST', '/copies', {**request, 'copy_index': invalid}, status=422)
    reader.request('POST', '/copies', {k: v for k, v in request.items() if k != 'parent_id'}, status=422)
    with ThreadPoolExecutor(4) as pool:
        jobs = list(pool.map(lambda _: reader.post('/copies', 202, **request), range(4)))
    assert len({j['id'] for j in jobs}) == 1
    job = jobs[0]
    path = '/copies/' + job['id']
    owner.request('GET', path, status=404)
    owner.request('DELETE', path, status=404)
    reader.request('POST', '/copies', {**request, 'parent_id': None}, status=409)
    done = wait(job)
    assert reader.post('/copies', 202, **request, copy_index=True) == done
    reader.request('POST', '/copies', {**request, 'copy_index': False}, status=409)
    assert done['completed_items'] == done['total_items'] == 5
    assert reader.get('/copies?limit=1&offset=0') == [done]
    assert json.loads(reader.request('DELETE', path)[1]) == done
    new_root, = done['root_ids']
    bundles = children(target)
    assert bundles['bundle (1)']['id'] == new_root
    check_copy_metadata(bundles['bundle (1)'], len(data))
    check_copy_metadata(bundles['bundle'], 0)
    assert set(children(new_root)) == {'level'}
    copied = children(children(new_root)['level']['id'])
    assert set(copied) == {'zero', 'empty', 'sample.txt'}
    assert not children(copied['empty']['id']) and not contents(reader, copied['zero']['id'])
    node = copied['sample.txt']
    check_copy_metadata(copied['empty'], 0)
    check_copy_metadata(node, None)
    assert node['size'] == len(data)
    assert node['owner_id'] == grantee['user_id'] and node['index_status'] == 'disabled'
    assert node['index_method'] == 'text' and node['id'] != file
    dest = node['id']
    assert reader.get(f'/nodes/{dest}/shares') == reader.get(f'/nodes/{dest}/links') == []
    owner.request('GET', f'/nodes/{dest}', status=404)
    assert contents(reader, dest) == data
    assert reader.request('GET', f'/files/{dest}/content', status=206, Range='bytes=-113')[1] == data[-113:]
    reader.request('PATCH', f'/nodes/{dest}', {'parent_id': None, 'name': 'sample.txt'})
    check_copy_metadata(children(target)['bundle (1)'], 0)
    other, = wait(submit(file))['root_ids']
    assert reader.get('/nodes/' + other)['name'] == 'sample (1).txt'
    reader.request('DELETE', '/nodes/' + other, status=204)
    assert contents(owner, file) == data

    db = psycopg2.connect(host='offline-db' if owner.host == 'storage-only' else 'postgres',
                          dbname='integration', user='postgres', password='integration')
    # Hold the staging row to pause a real worker between authorization and
    # allocation. No payload, source row or public tree is modified by the test.
    with db, db.cursor() as cur:
        for action in ('cancel', 'revoke'):
            cur.execute('SELECT pg_advisory_lock(193711,1)')
            active = submit(file, copy_index=False)
            cur.execute('SELECT dest_id FROM copy_items WHERE job_id=%s FOR UPDATE', (active['id'],))
            hidden, = cur.fetchone()
            cur.execute('SELECT pg_advisory_unlock(193711,1)')
            deadline = time.monotonic() + 15
            status_path = '/copies/' + active['id']
            while reader.get(status_path)['status'] != 'running':
                assert time.monotonic() < deadline
                time.sleep(0.05)
            reader.request('GET', '/nodes/' + hidden, status=404)
            reader.request('GET', f'/files/{hidden}/content', status=404)
            retry = dict(request_id=active['request_id'], node_ids=[file], parent_id=None)
            assert reader.post('/copies', 202, **retry, copy_index=False)['id'] == active['id']
            reader.request('POST', '/copies', retry, status=409)
            if action == 'cancel':
                reader.request('DELETE', status_path)
            else:
                owner.request('DELETE', f"/nodes/{root}/shares/{grantee['user_id']}", status=204)
            db.commit()
            wait(active, 'canceled' if action == 'cancel' else 'failed')
            reader.request('GET', '/nodes/' + hidden, status=404)
            deadline = time.monotonic() + 20
            while True:
                cur.execute('SELECT EXISTS(SELECT FROM purge_queue WHERE file_id=%s) OR '
                            'EXISTS(SELECT FROM fileloft_uploads WHERE id=%s) OR '
                            'EXISTS(SELECT FROM copy_items WHERE dest_id=%s)', (hidden, hidden, hidden))
                if not cur.fetchone()[0]:
                    break
                assert time.monotonic() < deadline
                time.sleep(0.1)
    # Inherited permission at the destination is independent of every source
    # grant. Exercise the exact depth bound and a mixed tree.
    source = folder(owner, 'deep')
    leaf = source
    for _ in range(62):
        leaf = folder(owner, 'sub', leaf)
    text = b'The coral telescope is on the balcony. ' + b'A bright sky over the sea. ' * 35
    original = upload(leaf, 'copy.txt', text)
    upload(leaf, 'unindexed.txt', text)
    upload(leaf, 'blank.txt', b'')
    broken = upload(leaf, 'broken.txt', b'bad')
    with db, db.cursor() as cur:
        cur.execute("UPDATE nodes SET index_status='failed',index_error='private' WHERE id=%s", (broken,))
    owner.post(f'/nodes/{source}/shares', username=grantee['username'])
    if wait_ready:
        owner.request('POST', f'/files/{original}/index', status=202)
        wait_ready(owner, original)
    else:
        # Simulate a previously indexed installation restarted with AI off.
        with db, db.cursor() as cur:
            cur.execute("UPDATE nodes SET index_status='ready',index_version=gen_random_uuid() "
                        'WHERE id=%s', (original,))
            cur.execute('INSERT INTO file_chunks SELECT gen_random_uuid(),id,index_version,%s '
                        'FROM nodes WHERE id=%s', (text.decode(), original))
    with db, db.cursor() as cur:
        cur.execute('SELECT username FROM users JOIN nodes ON nodes.owner_id=users.id '
                    'WHERE nodes.id=%s', (original,))
        username, = cur.fetchone()
    reader.post(f'/nodes/{target}/shares', username=username)
    # Declining applies both to a standalone ready file and to the entire
    # mixed tree. Allow unrelated background vector deletions, not reads/writes.
    before = generation(db, original) if wait_ready else None
    no_index = dict(request_id=str(uuid4()), node_ids=[source, original],
                    parent_id=target, copy_index=False)
    calls = VectorProxy.calls = []
    try:
        tree = wait(reader.post('/copies', 202, **no_index))
        standalone, = wait(submit(original, parent=target, copy_index=False))['root_ids']
    finally:
        VectorProxy.calls = None
    for _, path, body in calls:
        assert '/points/delete?' in path, path
        assert original.encode() not in body and standalone.encode() not in body
    assert reader.post('/copies', 202, **no_index) == tree
    reader.request('POST', '/copies', {**no_index, 'copy_index': True}, status=409)
    assert tree['total_items'] == 67
    plain_root, = tree['root_ids']
    listed = children(target)
    assert listed['deep']['id'] == plain_root and listed['copy.txt']['id'] == standalone
    total = 2 * len(text) + len(b'bad')
    check_copy_metadata(listed['deep'], total)
    check_copy_metadata(listed['copy.txt'], None)
    assert owner.get('/nodes/' + plain_root) == listed['deep']
    assert owner.get('/nodes?parent_id=' + plain_root) == reader.get('/nodes?parent_id=' + plain_root)
    ancestor = plain_root
    for _ in range(62):
        ancestor = children(ancestor)['sub']['id']
    plain_files = children(ancestor)
    assert set(plain_files) == {'copy.txt', 'blank.txt', 'unindexed.txt', 'broken.txt'}
    for item in [listed['copy.txt'], *plain_files.values()]:
        assert item['index_method'] == 'text' and item['index_status'] == 'disabled'
        assert not item['index_error']
    declined = plain_files['copy.txt']['id']
    assert all(declined.encode() not in body for _, _, body in calls)
    assert contents(reader, declined) == contents(reader, standalone) == text
    with db, db.cursor() as cur:
        cur.execute('SELECT EXISTS(SELECT FROM copy_items WHERE job_id=%s) OR '
                    'EXISTS(SELECT FROM file_chunks WHERE file_id IN (%s,%s)) OR '
                    'EXISTS(SELECT FROM nodes WHERE id IN (%s,%s) AND index_version IS NOT NULL)',
                    (tree['id'], declined, standalone, declined, standalone))
        assert not cur.fetchone()[0]
    if wait_ready:
        assert not points(declined) and not points(standalone)
        scoped = dict(query='Where is the coral telescope?', file_id=declined)
        assert not reader.post('/search', **scoped)
        reader.request('POST', f'/files/{declined}/index', status=202)
        wait_ready(reader, declined)
        assert reader.post('/search', **scoped)
        assert generation(db, original)[:3] == before[:3]
    assert contents(owner, original) == text
    copied_tree = wait(submit(source, original, parent=target, copy_index=True))
    check_copy_metadata(children(target)['deep (1)'], total)
    assert reader.get('/nodes/' + target)['folder_size_bytes'] == 2 * total + len(text)
    ancestor, = copied_tree['root_ids']
    assert copied_tree['total_items'] == 67
    for _ in range(62):
        ancestor = children(ancestor)['sub']['id']
    mixed = children(ancestor)
    assert mixed['unindexed.txt']['index_status'] == mixed['blank.txt']['index_status'] == 'disabled'
    assert mixed['broken.txt']['index_status'] == 'disabled' and not mixed['broken.txt']['index_error']
    fresh = mixed['copy.txt']
    assert fresh['index_status'] == ('ready' if wait_ready else 'failed')
    copied_file = fresh['id']
    assert contents(owner, copied_file) == text
    assert reader.get(f'/nodes/{copied_file}/shares') == []
    reader.request('PATCH', f'/nodes/{copied_file}', {'parent_id': None})
    owner.request('GET', f'/files/{copied_file}/content', status=404)
    owner.request('GET', '/nodes/' + copied_file, status=404)
    assert reader.get('/nodes/' + target)['folder_size_bytes'] == 2 * total
    if not wait_ready:
        assert fresh['index_error']
        reader.request('POST', f'/files/{copied_file}/index', status=503)
        with db, db.cursor() as cur:
            cur.execute('SELECT count(*) FROM file_chunks WHERE file_id=%s', (copied_file,))
            assert cur.fetchone() == (0,)
    else:
        query = {'query': 'Where is the coral telescope?', 'file_id': copied_file}
        assert_cloned(db, original, copied_file)
        hits = reader.post('/search', **query)
        sources = reader.post('/chat', **query)['sources']
        assert hits and sources and all(hit['file_id'] == copied_file for hit in hits + sources)
        plain = mixed['unindexed.txt']['id']
        assert reader.post('/search', query=query['query'], file_id=plain) == []
        reader.request('POST', f'/files/{plain}/index', status=202)
        wait_ready(reader, plain)
        assert reader.post('/search', query=query['query'], file_id=plain)
        direct, = wait(submit(original))['root_ids']
        node = reader.get('/nodes/' + direct)
        assert node['name'] == 'copy (1).txt' and node['index_method'] == 'text'
        assert_cloned(db, original, direct)
        before = generation(db, original)
        reader.request('POST', f'/files/{direct}/index', status=202)
        wait_ready(reader, direct)
        reader.request('DELETE', f'/nodes/{direct}', status=204)
        assert generation(db, original)[:2] == before[:2]

        # Pause a real upsert before it reaches Qdrant. Cancellation must
        # survive a PUT that lands *after* initial cleanup. A generation swap
        # instead preserves bytes and invalidates only this file's clone.
        for action in ('cancel', 'reindex'):
            received, release = VectorProxy.pause_clone(canceled=action == 'cancel')
            try:
                active = submit(original)
                assert received.wait(30)
                VectorProxy.clone_gate = None
                with db, db.cursor() as cur:
                    cur.execute('SELECT dest_id,dest_version,writing FROM copy_items WHERE job_id=%s',
                                (active['id'],))
                    hidden, version, writing = cur.fetchone()
                    assert writing and version
                reader.request('GET', '/nodes/' + hidden, status=404)
                if action == 'cancel':
                    reader.request('DELETE', '/copies/' + active['id'])
                    wait(active, 'canceled')
                    wait_cleanup(db, hidden, version, late=True)
                else:
                    owner.request('POST', f'/files/{original}/index', status=202)
                    wait_ready(owner, original)
            finally:
                VectorProxy.clone_gate = None
                release.set()
            if action == 'cancel':
                wait_cleanup(db, hidden, version)
                reader.request('GET', '/nodes/' + hidden, status=404)
            else:
                assert wait(active)['root_ids'] == [hidden]
                failed = reader.get('/nodes/' + hidden)
                assert failed['index_status'] == 'failed' and failed['index_error']
                assert contents(reader, hidden) == text
                reader.request('POST', f'/files/{hidden}/index', status=202)
                wait_ready(reader, hidden)
                wait_cleanup(db, hidden, version)
                assert generation(db, hidden)[0] != version
                assert contents(reader, hidden) == text

        # Grow the ready generation with real points, then lose the remaining
        # source points after the first batch was read. Even a successful PUT
        # must not leave the copy partially indexed.
        sample = points(original)[0]
        with db, db.cursor() as cur:
            cur.execute('INSERT INTO file_chunks SELECT gen_random_uuid(),file_id,version,content '
                        'FROM file_chunks CROSS JOIN generate_series(1,32) WHERE id=%s RETURNING id',
                        (sample['id'],))
            extra_ids = [row[0] for row in cur.fetchall()]
        qdrant('?wait=true', method='PUT', batch={'ids': extra_ids,
               'vectors': [sample['vector']] * len(extra_ids),
               'payloads': [sample['payload']] * len(extra_ids)})
        received, release = VectorProxy.pause_clone()
        try:
            active = submit(original)
            assert received.wait(30)
            with db, db.cursor() as cur:
                cur.execute('SELECT dest_id,dest_version FROM copy_items WHERE job_id=%s', (active['id'],))
                partial, version = cur.fetchone()
            qdrant('/delete?wait=true', points=[p['id'] for p in points(original)])
        finally:
            VectorProxy.clone_gate = None
            release.set()
        assert wait(active)['root_ids'] == [partial]
        assert reader.get('/nodes/' + partial)['index_status'] == 'failed'
        assert contents(reader, partial) == text
        wait_cleanup(db, partial, version)
        # Missing vectors do not affect other indexes in the same copy.
        second = upload(leaf, 'second.txt', text)
        owner.request('POST', f'/files/{second}/index', status=202)
        wait_ready(owner, second)
        folder_copy, = wait(submit(leaf))['root_ids']
        group = children(folder_copy)
        assert_cloned(db, second, group['second.txt']['id'])
        failed = group['copy.txt']
        assert failed['index_status'] == 'failed' and failed['index_error']
        assert contents(reader, failed['id']) == text and not points(failed['id'])
        assert not reader.post('/search', query=query['query'], file_id=failed['id'])
        assert reader.post('/search', **query)
        owner.request('DELETE', f"/nodes/{source}/shares/{grantee['user_id']}", status=204)
        reader.request('GET', '/nodes/' + original, status=404)
        assert reader.post('/search', **query)
        owner.request('DELETE', '/nodes/' + original, status=204)
        assert contents(reader, copied_file) == text and reader.post('/search', **query)
        owner.post(f'/nodes/{source}/shares', username=grantee['username'])
    extra = folder(owner, 'extra', leaf)
    folder(owner, 'overflow', extra)
    reader.request('POST', '/copies', dict(node_ids=[source], parent_id=None,
                                           request_id=str(uuid4())), status=413)
    db.close()
    assert reader.post('/copies', 202, **request) == done
    owner.request('DELETE', f'/nodes/{file}', status=204)
    assert contents(reader, dest) == data
    print('Independent copies, concurrent retries, cancellation and revocation passed')
