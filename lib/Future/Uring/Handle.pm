package Future::Uring::Handle;

use 5.020;
use warnings;
use experimental 'signatures';

require Future::Uring;

*ring = *Future::Uring::ring;
our $ring;

use IO::Uring qw/
	IORING_FSYNC_DATASYNC IOSQE_ASYNC IOSQE_IO_LINK IOSQE_IO_HARDLINK IOSQE_IO_DRAIN IORING_RECVSEND_POLL_FIRST
	IORING_TIMEOUT_ABS IORING_TIMEOUT_BOOTTIME IORING_TIMEOUT_REALTIME
	/;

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

sub new($class, $fh) {
	return bless { fh => $fh }, $class;
}

sub inner($self) {
	return $self->{fh};
}

sub accept($self, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	$ring->accept($self->{fh}, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			my $fh = $self->{fh}->new_from_fd($res, 'w+');
			$future->done(Future::Uring::Handle->new($fh));
		} else {
			local $! = -$res;
			$future->fail("accept: $!\n");
		}
	});
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub bind($self, $name, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->bind($self->{fh}, $name, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("bind: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub close($self, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->close($self->{fh}, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("close: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub connect($self, $name, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->connect($self->{fh}, $name, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("connect: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub fallocate($self, $offset, $length, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->fallocate($self->{fh}, $offset, $length, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("fallocate: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub fsync($self, %args) {
	my $future = Future::Uring::_Future->new;
	my $flags = $args{datasync} ? IORING_FSYNC_DATASYNC : 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->fsync($self->{fh}, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("fsync: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub listen($self, $size, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->listen($self->{fh}, $size, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("listen: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub ftruncate($self, $length, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->ftruncate($self->{fh}, $length, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("ftruncate: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub poll($self, $mask, %args) {
	my $future = Future::Uring::_PollFuture->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->poll($self->{fh}, $mask, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("poll: $!\n");
		} else {
			$future->done;
		}
	});
	$future->set_udata('uring_id', $id);
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub recv($self, $length, %args) {
	my $future = Future::Uring::_Future->new;
	my $buffer = "\0" x $length;
	my $flags = $args{flags} // 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->recv($self->{fh}, $buffer, $flags, $p_flags, $s_flags, sub($res, $flags) {
		if ($res > 0) {
			$future->done($res == $length ? $buffer : substr($buffer, 0, $res));
		} elsif ($res == 0) {
			$future->done;
		} else {
			local $! = -$res;
			$future->fail("recv: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub read($self, $length, %args) {
	my $future = Future::Uring::_Future->new;
	my $buffer = "\0" x $length;
	my $offset = $args{offset} // -1;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->read($self->{fh}, $buffer, $offset, $s_flags, sub($res, $flags) {
		if ($res > 0) {
			$future->done($res == $length ? $buffer : substr($buffer, 0, $res));
		} elsif ($res == 0) {
			$future->done;
		} else {
			local $! = -$res;
			$future->fail("read: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub read_into($self, $buffer, %args) {
	my $future = Future::Uring::_Future->new;
	my $offset = $args{offset} // -1;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->read($self->{fh}, $buffer, $offset, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($res);
		} else {
			local $! = -$res;
			$future->fail("read: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub send($self, $buffer, %args) {
	my $future = Future::Uring::_Future->new;
	my $flags = $args{flags} // 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->send($self->{fh}, $buffer, $flags, $p_flags, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($res);
		} else {
			local $! = -$res;
			$future->fail("send: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub sendto($self, $buffer, $name, %args) {
	my $future = Future::Uring::_Future->new;
	my $flags = $args{flags} // 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->sendto($self->{fh}, $buffer, $flags, $name, $p_flags, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($res);
		} else {
			local $! = -$res;
			$future->fail("sendto: $!\n");
		}
		($buffer, $name);
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub shutdown($self, $how, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->shutdown($self->{fh}, $how, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("shutdown: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub splice($self, $out_fh, $nbytes, %args) {
	my $future = Future::Uring::_Future->new;
	my $off_in = $args{off_in} // -1;
	my $off_out = $args{off_out} // -1;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->splice($self->{fh}, $off_in, $out_fh, $off_out, 0, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("splice: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

sub tee($self, $out_fh, $nbytes, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->tee($self->{fh}, $out_fh, $nbytes, 0, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("tee: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}


sub write($self, $buffer, %args) {
	my $future = Future::Uring::_Future->new;
	my $offset = $args{offset} // -1;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->write($self->{fh}, $buffer, $offset, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($res);
		} else {
			local $! = -$res;
			$future->fail("write: $!\n");
		}
		$buffer;
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

package
	Future::Uring::_PollFuture;

use parent -norequire, 'Future::Uring::_Future';

use IO::Uring qw/IORING_POLL_UPDATE_EVENTS/;

sub update($original, %args) {
	my $future = Future::Uring::_Future->new;
	my $old_id = $original->udata('uring_id');
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my ($flags, $mask) = (0, 0);
	if (defined $args{mask}) {
		$mask = $args{mask};
		$flags |= IORING_POLL_UPDATE_EVENTS;
	}
	$ring->ensure_sqes(2) if $args{timeout};
	my $id = $ring->poll_update($old_id, undef, $mask, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("poll_update: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	add_timeout($ring, \%args) if $args{timeout};
	return $future;
}

1;

# ABSTRACT: A Uring filehandle

