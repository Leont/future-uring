
use 5.026;
use warnings;
use experimental 'signatures';
use Object::Pad;

require Future::Uring;

*ring = *Future::Uring::ring;
our $ring;

class Future::Uring::Handle {
	use IO::Uring qw/IORING_FSYNC_DATASYNC IOSQE_ASYNC IOSQE_IO_LINK IOSQE_IO_HARDLINK IOSQE_IO_DRAIN IORING_RECVSEND_POLL_FIRST/;

	field $fh   :param :reader;

	my sub to_sflags($args) {
		my $result = 0;
		$result |= IOSQE_ASYNC       if $args->{async};
		$result |= IOSQE_IO_LINK     if $args->{link};
		$result |= IOSQE_IO_HARDLINK if $args->{hardlink};
		$result |= IOSQE_IO_DRAIN    if $args->{drain};
		return $result;
	}

	method accept(%args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		$ring->accept($fh, $s_flags, sub($res, $flags) {
			if ($res >= 0) {
				open my $fh, "+<&=", $res;
				$future->done(Future::Uring::Handle->new(ring => $ring, fh => $fh));
			} else {
				local $! = -$res;
				$future->fail("accept: $!\n");
			}
		});
		return $future;
	}

	method bind($name, %args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->bind($fh, $name, $s_flags, sub($res, $flags) {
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

	method close(%args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->close($fh, $s_flags, sub($res, $flags) {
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

	method connect($name, %args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->connect($fh, $name, $s_flags, sub($res, $flags) {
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

	method fallocate($offset, $length, %args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->fallocate($fh, $offset, $length, $s_flags, sub($res, $flags) {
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

	method fsync(%args) {
		my $future = Future::Uring::_Future->new;
		my $flags = $args{datasync} ? IORING_FSYNC_DATASYNC : 0;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->fsync($fh, $flags, $s_flags, sub($res, $flags) {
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

	method listen($size, %args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->listen($fh, $size, $s_flags, sub($res, $flags) {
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

	method ftruncate($length, %args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->ftruncate($fh, $length, $s_flags, sub($res, $flags) {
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

	method poll($mask, %args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->poll($fh, $mask, $s_flags, sub($res, $flags) {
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


	method recv($length, %args) {
		my $future = Future::Uring::_Future->new;
		my $buffer = "\0" x $length;
		my $flags = $args{flags} // 0;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
		my $id = $ring->recv($fh, $buffer, $flags, $p_flags, $s_flags, sub($res, $flags) {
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

	method read($length, %args) {
		my $future = Future::Uring::_Future->new;
		my $buffer = "\0" x $length;
		my $offset = $args{offset} // -1;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->read($fh, $buffer, $offset, $s_flags, sub($res, $flags) {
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

	method read_into($buffer, %args) {
		my $future = Future::Uring::_Future->new;
		my $offset = $args{offset} // -1;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->read($fh, $buffer, $offset, $s_flags, sub($res, $flags) {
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

	method send($buffer, %args) {
		my $future = Future::Uring::_Future->new;
		my $flags = $args{flags} // 0;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
		my $id = $ring->send($fh, $buffer, $flags, $p_flags, $s_flags, sub($res, $flags) {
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

	method sendto($buffer, $name, %args) {
		my $future = Future::Uring::_Future->new;
		my $flags = $args{flags} // 0;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $p_flags = $args{poll_first} ? IORING_RECVSEND_POLL_FIRST : 0;
		my $id = $ring->sendto($fh, $buffer, $flags, $name, $p_flags, $s_flags, sub($res, $flags) {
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

	method shutdown($how, %args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->shutdown($fh, $how, $s_flags, sub($res, $flags) {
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

	method splice($out_fh, $nbytes, %args) {
		my $future = Future::Uring::_Future->new;
		my $off_in = $args{off_in} // -1;
		my $off_out = $args{off_out} // -1;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->splice($fh, $off_in, $out_fh, $off_out, 0, $s_flags, sub($res, $flags) {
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

	method tee($out_fh, $nbytes, %args) {
		my $future = Future::Uring::_Future->new;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->tee($fh, $out_fh, $nbytes, 0, $s_flags, sub($res, $flags) {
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
	

	method write($buffer, %args) {
		my $future = Future::Uring::_Future->new;
		my $offset = $args{offset} // -1;
		my $s_flags = %args ? to_sflags(\%args) : 0;
		my $id = $ring->write($fh, $buffer, $offset, $s_flags, sub($res, $flags) {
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
}

# PODNAME: Future::Uring::Handle
# ABSTRACT: A Uring filehandle
1;
