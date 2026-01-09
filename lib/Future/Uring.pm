package Future::Uring;

use 5.020;
use warnings;
use experimental 'signatures';

use IO::Uring
	qw/IOSQE_ASYNC IOSQE_IO_LINK IOSQE_IO_HARDLINK IOSQE_IO_DRAIN/,
	qw/IORING_TIMEOUT_ABS IORING_TIMEOUT_BOOTTIME IORING_TIMEOUT_REALTIME IORING_TIMEOUT_ETIME_SUCCESS/,
	qw/IORING_FSYNC_DATASYNC AT_SYMLINK_FOLLOW RENAME_EXCHANGE RENAME_NOREPLACE AT_REMOVEDIR/,
	qw/P_PID P_PGID P_PIDFD P_ALL WEXITED WSTOPPED WCONTINUED WNOWAIT/;
use Carp 'croak';
use Errno qw/ETIME ECANCELED/;
use Fcntl qw/O_RDONLY O_RDWR O_WRONLY O_APPEND O_CREAT O_DIRECT O_DSYNC O_EXCL O_NOFOLLOW O_SYNC O_TMPFILE/;
use IO::File;
use IO::Socket;
use Signal::Info qw/CLD_EXITED/;
use Time::Spec;

use Future::Uring::Handle;

our $ring = IO::Uring->new(32);

my sub to_sflags($args) {
	my $result = 0;
	$result |= IOSQE_ASYNC       if $args->{async};
	$result |= IOSQE_IO_LINK     if $args->{link} || $args->{timeout};
	$result |= IOSQE_IO_HARDLINK if $args->{hardlink};
	$result |= IOSQE_IO_DRAIN    if $args->{drain};
	return $result;
}

my %clocks = (
	monotonic => 0,
	boottime  => IORING_TIMEOUT_BOOTTIME,
	realtime  => IORING_TIMEOUT_REALTIME,
);

my sub add_timeout($ring, $args) {
	my $time_spec = ref $args->{timeout} ? $args->{timeout} : Time::Spec->new($args->{timeout});
	my ($flags, $s_flags) = (0, 0);
	$flags |= $clocks{$args->{timeout_clock}} // croak("No such clock $args->{timeout_clock}") if $args->{timeout_clock};
	$flags |= IORING_TIMEOUT_ABS if $args->{timeout_absolute};
	$s_flags |= IOSQE_IO_LINK    if $args->{link};
	$ring->link_timeout($time_spec, $flags, $s_flags);
}

sub to_handle($fh) {
	return Future::Uring::Handle->new($fh);
}

sub run_once($timeout = undef) {
	if (defined $timeout and $timeout != 0) {
		my $timespec = ref($timeout) ? $timeout : Time::Spec->new($timeout);
		$ring->run_once(1, $timespec);
	} else {
		$ring->run_once(not defined $timeout);
	}
}

sub link($old_path, $new_path, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $flags = $args{follow_symlink} ? AT_SYMLINK_FOLLOW : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->link($old_path, $new_path, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("link: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub linkat($old_dir, $old_path, $new_dir, $new_path, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $flags = $args{follow_symlink} ? AT_SYMLINK_FOLLOW : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->linkat($old_dir, $old_path, $new_dir, $new_path, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("link: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub mkdir($path, $mode, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->mkdir($path, $mode, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("mkdir: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub mkdirat($dir, $path, $mode, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->mkdirat($dir, $path, $mode, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("mkdirat: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub nop(%args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = to_sflags(\%args);
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->nop($s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("nop: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

my %main_flags = (
	'<'   => O_RDONLY,
	'+<'  => O_RDWR,
	'>'   => O_WRONLY,
	'+>'  => O_RDWR | O_CREAT,
	'>>'  => O_APPEND,
);

my %extra_flags = (
	direct    => O_DIRECT,
	d_sync    => O_DSYNC,
	exclusive => O_EXCL,
	no_follow => O_NOFOLLOW,
	sync      => O_SYNC,
	tempfile  => O_TMPFILE
);

use subs 'open';

sub open($filename, $open_mode = '<', %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = to_sflags(\%args);
	my $flags = $main_flags{$open_mode} // croak("Unknown mode '$open_mode'");
	for my $key (keys %extra_flags) {
		$flags |= $extra_flags{$key} if $args{$key};
	}
	my $mode = $args{mode} || 0777;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->open($filename, $flags, $mode, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			open my $fh, "$open_mode&=", $res;
			$future->done(Future::Uring::Handle->new($fh));
		} else {
			local $! = -$res;
			$future->fail("open: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub openat($base_dir, $filename, $open_mode = '<', %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = to_sflags(\%args);
	my $flags = $main_flags{$open_mode} // croak("Unknown mode '$open_mode'");
	for my $key (keys %extra_flags) {
		$flags |= $extra_flags{$key} if $args{$key};
	}
	my $mode = $args{mode} || 0777;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->openat($base_dir, $filename, $flags, $mode, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			open my $fh, "$open_mode&=", $res;
			$future->done(Future::Uring::Handle->new($fh));
		} else {
			local $! = -$res;
			$future->fail("openat: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub rename($old_path, $new_path, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $flags = 0;
	$flags |= RENAME_EXCHANGE if $args{exchange};
	$flags |= RENAME_NOREPLACE if $args{no_replace};
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->rename($old_path, $new_path, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("rename: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub renameat($old_dir, $old_path, $new_dir, $new_path, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $flags = $args{follow_symlink} ? AT_SYMLINK_FOLLOW : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->renameat($old_dir, $old_path, $new_dir, $new_path, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("rename: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub socket($domain, $type, $protocols, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	$ring->socket($domain, $type, $protocols, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			open my $fh, "+<&=", $res;
			$future->done(Future::Uring::Handle->new($fh));
		} else {
			local $! = -$res;
			$future->fail("socket: $!\n");
		}
	});
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub timeout_for($seconds, %args) {
	my $future = Future::Uring::_Future->new;
	my $time_spec = ref $seconds ? $seconds : Time::Spec->new($seconds);
	my $clock_id = $args{clock} ? $clocks{$args{clock}} // croak("No such clock $args{clock}") : 0;
	my $flags = $clock_id | IORING_TIMEOUT_ETIME_SUCCESS;
	my $counter = $args{counter} // 0;
	my $s_flags = to_sflags(\%args);
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->timeout($time_spec, $counter, $flags, $s_flags, sub($res, $flags) {
		if ($res != -ETIME) {
			local $! = -$res;
			$future->fail("timeout_for: $!\n");
		} else {
			$future->done;
		}
		$time_spec;
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub timeout_until($seconds, %args) {
	my $future = Future::Uring::_Future->new;
	my $time_spec = ref $seconds ? $seconds : Time::Spec->new($seconds);
	my $clock_id = $args{clock} ? $clocks{$args{clock}} // croak("No such clock $args{clock}") : IORING_TIMEOUT_REALTIME;
	my $flags = $clock_id | IORING_TIMEOUT_ETIME_SUCCESS | IORING_TIMEOUT_ABS;
	my $counter = $args{counter} // 0;
	my $s_flags = to_sflags(\%args);
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->timeout($time_spec, $counter, $flags, $s_flags, sub($res, $flags) {
		if ($res != -ETIME) {
			local $! = -$res;
			$future->fail("timeout_until: $!\n");
		} else {
			$future->done;
		}
		$time_spec;
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub timeout_remove() {}
sub timeout_update() {}

sub unlink($path, %args) {
	my $future = Future::Uring::_Future->new;
	my $flags = $args{rmdir} ? AT_REMOVEDIR : 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->unlink($path, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("unlink: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub unlinkat($dir, $path, %args) {
	my $future = Future::Uring::_Future->new;
	my $flags = $args{rmdir} ? AT_REMOVEDIR : 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->unlinkat($dir, $path, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("unlinkat: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

my %types = (
	pid   => P_PID,
	pgid  => P_PGID,
	pidfd => P_PIDFD,
	all   => P_ALL,
);

my %events = (
	existed   => WEXITED,
	stopped   => WSTOPPED,
	continued => WCONTINUED,
);

sub waitid($type_name, $id, %args) {
	my $future = Future::Uring::_Future->new;
	my $type = $types{$type_name} // croak "Unknown wait type $type_name";
	my $info = Signal::Info->new;
	my $s_flags = to_sflags(\%args);
	my $event = defined $args{event} ? $events{$args{event}} // croak("No such event $args{event}") : WEXITED;
	$event |= WNOWAIT if $args{nowait};
	$ring->ensure_sqes(2) if $args{timeout};

	my $ident = $ring->waitid($type, $id, $info, $event, 0, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($info);
		} else {
			$future->fail("waitid: $!");
		}
	});
	$future->on_cancel(sub { $ring->cancel($ident, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub waitpid($pid, %args) {
	my $future = Future::Uring::_Future->new;
	my $info = Signal::Info->new;
	my $s_flags = to_sflags(\%args);
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->waitid(P_PID, $pid, $info, WEXITED, 0, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($info->code == CLD_EXITED ? ($info->status << 8) : $info->status);
		} else {
			$future->fail("waitpid: $!");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub waitall(%args) {
	my $future = Future::Uring::_Future->new;
	my $info = Signal::Info->new;
	my $s_flags = to_sflags(\%args);
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->waitid(P_ALL, -1, $info, WEXITED, 0, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($info->code == CLD_EXITED ? ($info->status << 8) : $info->status);
		} else {
			$future->fail("waitall: $!");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

# ABSTRACT: Future-returning io_uring functions

package
	Future::Uring::_Future;

use parent 'Future';

sub await($self) {
	$ring->run_once until $self->is_ready;
	return $self;
}

=head1 DESCRIPTION

=head1 FUNCTIONS

Some text about the functions

=func run_once($timeout)

=func link

 sub link($old_path, $new_path, %args)

=func linkat

 linkat($old_dir, $old_path, $new_dir, $new_path, %args)

=func mkdir

=func mkdirat

=func nop

=func open

=func openat

=func rename

=func renameat

=func socket

=func timeout_for

=func timeout_until

=func timeout_remove

=func timeout_update

=func unlink

=func unlinkat

=func waitid

=func waitpid

=func waitall

=func to_handle



1;

# ABSTRACT: Future returning uring methods
