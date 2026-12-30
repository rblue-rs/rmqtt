enum ValidationKind { error, unsupported, warn }

class ValidationIssue {
  const ValidationIssue({
    required this.field,
    required this.kind,
    required this.code,
    required this.message,
  });

  final String field;
  final ValidationKind kind;
  final int code;
  final String message;

  bool get blocksConnect =>
      kind == ValidationKind.error || kind == ValidationKind.unsupported;
}
