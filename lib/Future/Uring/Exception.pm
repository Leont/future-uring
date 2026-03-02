package Future::Uring::Exception;

use 5.020;
use warnings;
use experimental 'signatures';
use overload '""' => sub($self, $other, $flipped) {
	return $self->to_string;
};

require Future::Uring;

sub new($class, $operation, $res, $filename, $line) {
	my $error = do { local $! = -$res; "$!" };
	return bless {
		operation => $operation,
		errno     => -$res,
		error     => $error,
		filename  => $filename,
		line      => $line,
	}, $class;
}

sub operation($self) {
	return $self->{operation};
}

sub errno($self) {
	return $self->{errno};
}

sub error($self) {
	return $self->{error};
}

sub filename($self) {
	return $self->{filename};
}

sub line($self) {
	return $self->{line};
}

sub to_string($self) {
	return "$self->{operation}: $self->{error} at $self->{filename} line $self->{line}\n";
}

sub PROPAGATE($self, $filename, $line) {
	return bless {
		operation => $self->{operation},
		errno     => $self->{errno},
		error     => $self->{error},
		filename  => $filename,
		line      => $line,
	}, ref $self;
}

1;

# ABSTRACT: an exception from Future::Uring

=head1 DESCRIPTION

=method operation

This returns the operation that caused the error (e.g. C<'resv'>).

=method errno

This returns the error code (e.g. C<EPIPE>) that caused the error.

=method error

This returns the error string (e.g. "") for the error.

=method filename

The filename where the error originated.

=method line

The line number in the file where the error originated.

=method to_string

This stringifies the error to something like C<"$operation: $error_message\n">.

=begin Pod::Coverage

new
PROPAGATE

=end Pod::Coverage
