package pt.tecnico.blockchainist.node.grpc;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import pt.tecnico.blockchainist.util.DebugLog;
import pt.tecnico.blockchainist.util.GrpcMetadataKeys;

public class MetadataInterceptor implements ServerInterceptor {

    private static final Metadata.Key<String> NODE_DELAY_KEY = Metadata.Key.of(
            GrpcMetadataKeys.NODE_DELAY, Metadata.ASCII_STRING_MARSHALLER);

    private static final Metadata.Key<String> SESSION_ID_KEY = Metadata.Key.of(
            GrpcMetadataKeys.SESSION_ID, Metadata.ASCII_STRING_MARSHALLER);

    public static final Context.Key<String> SESSION_ID_CTX_KEY = Context.key("session_id");

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call,
            Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {

        String sessionId = headers.get(SESSION_ID_KEY);
        
        if (sessionId == null || sessionId.trim().isEmpty()) {
            DebugLog.log("Interceptor", "Request rejected: Missing Session ID in metadata.");
            // Close the call immediately with an error status
            call.close(Status.INVALID_ARGUMENT.withDescription("Session ID is required in metadata"), new Metadata());
            return new ServerCall.Listener<ReqT>() {}; 
        }

        String delayValue = headers.get(NODE_DELAY_KEY);
        if (delayValue != null) {
            try {
                int delaySeconds = Integer.parseInt(delayValue);
                if (delaySeconds > 0) {
                    DebugLog.log("Interceptor", "Applying delay of " + delaySeconds + "s for session " + sessionId);
                    Thread.sleep(delaySeconds * 1000L);
                }
            } catch (Exception e) {
                DebugLog.log("Interceptor", "Invalid delay format: " + delayValue);
            }
        }

        // Pass the validated Session ID to the service via Context
        Context context = Context.current().withValue(SESSION_ID_CTX_KEY, sessionId);
        
        return Contexts.interceptCall(context, call, headers, next);
    }
}
