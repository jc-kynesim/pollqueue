project('pollqueue', 'c',
	version : '0.1.2',
	default_options: ['warning_level=3',
		'werror=true',
		'buildtype=debugoptimized',
		'default_library=static']
)

threads_dep = dependency('threads')
pollqueue_deps = [ threads_dep ]

pollqueue_lib = library('pollqueue',
	'pollqueue.c',
	dependencies : pollqueue_deps,
	install : true)

install_headers('pollqueue.h')

pkg = import('pkgconfig')
pkg.generate(pollqueue_lib,
	description : 'Simple polling dispatcher')

pollqueue_dep = declare_dependency(
	link_with : pollqueue_lib,
	dependencies : pollqueue_deps,
	include_directories : [ include_directories('.') ])

meson.override_dependency('pollqueue', pollqueue_dep)

if not meson.is_subproject()
    subdir('test')
endif
