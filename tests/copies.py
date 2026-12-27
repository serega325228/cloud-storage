import json
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import psycopg2


def check_copies(owner, reader, grantee, chunk, wait_ready=None):
    def folder(client, name, parent=None):
        return client.post('/folders', 201, name=name, parent_id=parent)['id']

    def upload(parent, name, data):
        item = owner.post('/files', 201, name=name, parent_id=parent, size=len(data))['id']
        if data:
            chunk(owner, f'/files/{item}/content', 0, data)
        return item

    def submit(*ids, parent=None):
        return reader.post('/copies', 202, node_ids=ids, parent_id=parent, request_id=str(uuid4()))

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
    assert done['completed_items'] == done['total_items'] == 5
    assert reader.get('/copies?limit=1&offset=0') == [done]
    assert json.loads(reader.request('DELETE', path)[1]) == done
    new_root, = done['root_ids']
    assert children(target)['bundle (1)']['id'] == new_root
    assert set(children(new_root)) == {'level'}
    copied = children(children(new_root)['level']['id'])
    assert set(copied) == {'zero', 'empty', 'sample.txt'}
    assert not children(copied['empty']['id']) and not contents(reader, copied['zero']['id'])
    node = copied['sample.txt']
    assert node['owner_id'] == grantee['user_id'] and node['index_status'] == 'disabled'
    assert node['index_method'] == 'text' and node['id'] != file
    dest = node['id']
    assert reader.get(f'/nodes/{dest}/shares') == reader.get(f'/nodes/{dest}/links') == []
    owner.request('GET', f'/nodes/{dest}', status=404)
    assert contents(reader, dest) == data
    assert reader.request('GET', f'/files/{dest}/content', status=206, Range='bytes=-113')[1] == data[-113:]
    reader.request('PATCH', f'/nodes/{dest}', {'parent_id': None, 'name': 'sample.txt'})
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
            active = submit(file)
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
    # grant. Exercise the exact depth bound and a later explicit index request.
    source = folder(owner, 'deep')
    leaf = source
    for _ in range(62):
        leaf = folder(owner, 'sub', leaf)
    text = b'The coral telescope is on the balcony.'
    original = upload(leaf, 'copy.txt', text)
    owner.post(f'/nodes/{source}/shares', username=grantee['username'])
    if wait_ready:
        owner.request('POST', f'/files/{original}/index', status=202)
        wait_ready(owner, original)
    with db, db.cursor() as cur:
        cur.execute('SELECT username FROM users JOIN nodes ON nodes.owner_id=users.id '
                    'WHERE nodes.id=%s', (original,))
        username, = cur.fetchone()
    reader.post(f'/nodes/{target}/shares', username=username)
    copied_tree = wait(submit(source, original, parent=target))
    ancestor, = copied_tree['root_ids']
    assert copied_tree['total_items'] == 64
    for _ in range(62):
        ancestor = children(ancestor)['sub']['id']
    fresh = children(ancestor)['copy.txt']
    assert fresh['index_status'] == 'disabled'
    copied_file = fresh['id']
    assert contents(owner, copied_file) == text
    assert reader.get(f'/nodes/{copied_file}/shares') == []
    reader.request('PATCH', f'/nodes/{copied_file}', {'parent_id': None})
    owner.request('GET', f'/files/{copied_file}/content', status=404)
    if wait_ready:
        query = {'query': 'Where is the coral telescope?', 'file_id': copied_file}
        assert reader.post('/search', **query) == []
        reader.request('POST', f'/files/{copied_file}/index', status=202)
        wait_ready(reader, copied_file)
        assert reader.post('/search', **query)[0]['file_id'] == copied_file
        with db, db.cursor() as cur:
            cur.execute('SELECT count(DISTINCT index_version) FROM nodes WHERE id IN (%s,%s)',
                        (original, copied_file))
            assert cur.fetchone() == (2,)
    extra = folder(owner, 'extra', leaf)
    folder(owner, 'overflow', extra)
    reader.request('POST', '/copies', dict(node_ids=[source], parent_id=None,
                                           request_id=str(uuid4())), status=413)
    db.close()
    assert reader.post('/copies', 202, **request) == done
    owner.request('DELETE', f'/nodes/{file}', status=204)
    assert contents(reader, dest) == data
    print('Independent copies, concurrent retries, cancellation and revocation passed')
