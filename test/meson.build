tests = [
    'finish',
    'timer',
    'exit',
    'delete',
    'pollfail',
]

foreach t : tests
    exe = executable('test_' + t,
        'test_' + t + '.c',
        dependencies : [
			threads_dep,
			pollqueue_dep,
        ],
    )
    # Most tests check timings so don't run in parallel
    test(t, exe, is_parallel : false, timeout : 30)
endforeach
