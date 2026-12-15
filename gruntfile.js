'use strict';

var childProcess = require('child_process');

module.exports = function(grunt) {
	// Unified Watch Object
	var watchFiles = {
		libJS: ['gruntfile.js', 'index.js', 'lib/**/*.js'],
		testJS: ['test/**/*.js']
	};

	// Project Configuration
	grunt.initConfig({
		pkg: grunt.file.readJSON('package.json'),
		env: {
			test: {
				NODE_ENV: 'test'
			}
		},
		watch: {
			libJS: {
				files: watchFiles.libJS.concat(watchFiles.testJS),
				tasks: ['jshint'],
				options: {
					livereload: true
				}
			}
		},
		jshint: {
			all: {
				src: watchFiles.libJS.concat(watchFiles.testJS),
				options: {
					jshintrc: true
				}
			}
		},
		mochaTest: {
			test : {
				src: watchFiles.testJS,
				options : {
					reporter: 'spec',
					timeout: 5000,
					noFail: false
				}
			}
		}
	});

	// Load NPM tasks
	require('load-grunt-tasks')(grunt);

	// Lint task(s).
	grunt.registerTask('lint', ['jshint']);

	// Mocha CLI task (Mocha 12 is ESM; grunt-mocha-test fails under require() on Node 20/22).
	grunt.registerTask('mocha', 'Run Mocha tests', function () {
		var done = this.async();
		var finished = false;
		var finish = function (ok) {
			if (!finished) {
				finished = true;
				done(ok);
			}
		};
		var args = [
			require.resolve('mocha/bin/mocha.js'),
			'--reporter', 'spec',
			'--timeout', '5000'
		].concat(grunt.file.expand(watchFiles.testJS));
		var child = childProcess.spawn(process.execPath, args, { stdio: 'inherit' });
		child.on('error', function (err) {
			grunt.log.error(err);
			finish(false);
		});
		child.on('exit', function (code) {
			finish(code === 0);
		});
	});

	// Test task.
	grunt.registerTask('test', ['lint', 'env:test', 'mocha']);

	// Default task(s).
	grunt.registerTask('default', ['test']);
};
