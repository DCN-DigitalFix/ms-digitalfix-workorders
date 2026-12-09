package cl.duoc.ms_digitalfix_workorders.exception;

/** El ID calculado para una orden nueva ya esta en uso: guardarla reemplazaria a la existente. */
public class IdDuplicadoException extends RuntimeException {
    public IdDuplicadoException(String message) {
        super(message);
    }
}
