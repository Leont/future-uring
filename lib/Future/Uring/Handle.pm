package Future::Uring::Handle;

use 5.020;
use warnings;
use experimental 'signatures';

require Future::Uring;

*ring = *Future::Uring::ring;
our $ring;

use IO::Uring qw/IORING_FSYNC_DATASYNC IOSQE_ASYNC IOSQE_IO_LINK IOSQE_IO_HARDLINK IOSQE_IO_DRAIN IORING_RECVSEND_POLL_FIRST/;

my sub to_sflags($args) {
	my $result = 0;
	$result |= IOSQE_ASYNC       if $args->{async};
	$result |= IOSQE_IO_LINK     if $args->{link};
	$result |= IOSQE_IO_HARDLINK if $args->{hardlink};
	$result |= IOSQE_IO_DRAIN    if $args->{drain};
	return $result;
}

sub new($class, $fh) {
	return bless { fh => $fh }, $class;
}

sub accept($self, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	$ring->accept($self->{fh}, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			open my $fh, "+<&=", $res;
			$future->done(Future::Uring::Handle->new($fh));
		} else {
			local $! = -$res;
			$future->fail("accept: $!\n");
		}
	});
	return $future;
}

sub bind($self, $name, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->bind($self->{fh}, $name, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("bind: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub close($self, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->close($self->{fh}, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("close: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub connect($self, $name, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->connect($self->{fh}, $name, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("connect: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub fallocate($self, $offset, $length, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->fallocate($self->{fh}, $offset, $length, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("fallocate: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub fsync($self, %args) {
	my $future = Future::Uring::_Future->new;
	my $flags = $args{datasync} ? IORING_FSYNC_DATASYNC : 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->fsync($self->{fh}, $flags, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("fsync: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub listen($self, $size, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->listen($self->{fh}, $size, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("listen: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub ftruncate($self, $length, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->ftruncate($self->{fh}, $length, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("ftruncate: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub poll($self, $mask, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->poll($self->{fh}, $mask, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("poll: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub recv($self, $length, %args) {
	my $future = Future::Uring::_Future->new;
	my $buffer = "\0" x $length;
	my $flags = $args{flags} // 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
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
	return $future;
}

sub read($self, $length, %args) {
	my $future = Future::Uring::_Future->new;
	my $buffer = "\0" x $length;
	my $offset = $args{offset} // -1;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->read($self->{fh}, $buffer, $offset, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($res == $length ? $buffer : substr($buffer, 0, $res));
		} else {
			local $! = -$res;
			$future->fail("read: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub read_into($self, $buffer, %args) {
	my $future = Future::Uring::_Future->new;
	my $offset = $args{offset} // -1;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->read($self->{fh}, $buffer, $offset, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($res);
		} else {
			local $! = -$res;
			$future->fail("read: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub send($self, $buffer, %args) {
	my $future = Future::Uring::_Future->new;
	my $flags = $args{flags} // 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
	my $id = $ring->send($self->{fh}, $buffer, $flags, $p_flags, $s_flags, sub($res, $flags) {
		if ($res >= 0) {
			$future->done($res);
		} else {
			local $! = -$res;
			$future->fail("send: $!\n");
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub sendto($self, $buffer, $name, %args) {
	my $future = Future::Uring::_Future->new;
	my $flags = $args{flags} // 0;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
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
	return $future;
}

sub shutdown($self, $how, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->shutdown($self->{fh}, $how, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("shutdown: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub splice($self, $out_fh, $nbytes, %args) {
	my $future = Future::Uring::_Future->new;
	my $off_in = $args{off_in} // -1;
	my $off_out = $args{off_out} // -1;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->splice($self->{fh}, $off_in, $out_fh, $off_out, 0, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("splice: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}

sub tee($self, $out_fh, $nbytes, %args) {
	my $future = Future::Uring::_Future->new;
	my $s_flags = %args ? to_sflags(\%args) : 0;
	my $id = $ring->tee($self->{fh}, $out_fh, $nbytes, 0, $s_flags, sub($res, $flags) {
		if ($res < 0) {
			local $! = -$res;
			$future->fail("tee: $!\n");
		} else {
			$future->done;
		}
	});
	$future->on_cancel(sub { $ring->cancel($id, 0, 0) });
	return $future;
}


sub write($self, $buffer, %args) {
	my $future = Future::Uring::_Future->new;
	my $offset = $args{offset} // -1;
	my $s_flags = %args ? to_sflags(\%args) : 0;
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
	return $future;
}

# ABSTRACT: A Uring filehandle
1;
