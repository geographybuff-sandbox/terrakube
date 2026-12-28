package io.terrakube.registry.service.module;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.models.BlobStorageException;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import io.terrakube.client.TerrakubeClient;
import io.terrakube.client.model.organization.module.Module;
import io.terrakube.client.model.organization.module.ModuleAttributes;
import io.terrakube.client.model.organization.module.Relationships;
import io.terrakube.client.model.organization.module.SshData;
import io.terrakube.client.model.organization.module.version.ModuleVersion;
import io.terrakube.client.model.organization.module.version.ModuleVersionAttributes;
import io.terrakube.client.model.organization.workspace.VcsData;
import io.terrakube.client.model.response.Response;
import io.terrakube.registry.plugin.storage.StorageService;
import io.terrakube.registry.plugin.storage.StorageUnavailableException;
import io.terrakube.registry.plugin.storage.aws.AwsStorageServiceImpl;
import io.terrakube.registry.plugin.storage.azure.AzureStorageServiceImpl;
import io.terrakube.registry.plugin.storage.gcp.GcpStorageServiceImpl;
import io.terrakube.registry.plugin.storage.local.LocalStorageServiceImpl;
import io.terrakube.registry.service.git.GitService;
import io.terrakube.registry.service.search.CommonSearchService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Two registry replicas on one storage backend, one of which clones a tag before it moves and stores it late. */
@Timeout(60)
class ModuleServiceImplLateCloneTest {

    enum Backend { S3, AZURE, GCS, LOCAL }

    @TempDir
    Path tempDir;

    private String userHome;
    // The code the tag points at, the commit the API has recorded for the version, and the stored archive.
    private volatile String tag = "old";
    private volatile String recorded = "old";
    private volatile boolean apiDown;
    private volatile byte[] archive;

    private final CountDownLatch cloned = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    @BeforeEach
    void setUp() {
        userHome = System.getProperty("user.home");
        System.setProperty("user.home", tempDir.resolve("home").toString());
    }

    @AfterEach
    void restoreUserHome() {
        System.setProperty("user.home", userHome);
    }

    @ParameterizedTest
    @CsvSource({"S3,true", "S3,false", "AZURE,true", "AZURE,false", "GCS,true", "GCS,false", "LOCAL,true", "LOCAL,false"})
    void aCloneOfTheOldCommitThatIsStoredAfterTheDeletionDoesNotStay(Backend backend, boolean otherReplicaStores)
            throws Exception {
        CompletableFuture<Void> late = startLateClone(backend);
        moveTagAndRefresh(backend, "new");
        if (otherReplicaStores) {
            resolve(replica(backend, () -> { }));
            assertThat(stored(backend)).isEqualTo("new");
        }
        release.countDown();
        settle(late);

        resolve(replica(backend, () -> { }));
        assertThat(stored(backend)).isEqualTo("new");
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void aCloneOfADeletedTagDoesNotStay(Backend backend) throws Exception {
        CompletableFuture<Void> late = startLateClone(backend);
        moveTagAndRefresh(backend, null);
        release.countDown();

        assertThatThrownBy(() -> late.get(30, TimeUnit.SECONDS)).hasMessageContaining("changed while it was packed");
        assertThat(stored(backend)).isNull();
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void anArchiveThatCannotBeCheckedDoesNotStay(Backend backend) throws Exception {
        CompletableFuture<Void> late = startLateClone(backend);
        apiDown = true;
        release.countDown();

        assertThatThrownBy(() -> late.get(30, TimeUnit.SECONDS)).hasMessageContaining("API is down");
        assertThat(stored(backend)).isNull();
    }

    private CompletableFuture<Void> startLateClone(Backend backend) {
        ModuleServiceImpl slow = replica(backend, () -> {
            cloned.countDown();
            await(release);
        });
        CompletableFuture<Void> late = CompletableFuture.runAsync(() -> resolve(slow));
        await(cloned);
        return late;
    }

    /** The tag moves, the refresh records it, and after its commit the API deletes the archive. */
    private void moveTagAndRefresh(Backend backend, String commit) {
        tag = commit;
        recorded = commit;
        storage(backend, null).deleteModule("org", "module", "aws", "1.0.0");
    }

    /** Azure refuses to overwrite the other replica's archive, so the late download may also end with an error. */
    private static void settle(CompletableFuture<Void> late) throws Exception {
        try {
            late.get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            assertThat(e).hasCauseInstanceOf(StorageUnavailableException.class);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void resolve(ModuleServiceImpl replica) {
        replica.getModuleVersionPath("org", "module", "aws", "1.0.0");
    }

    private ModuleServiceImpl replica(Backend backend, Runnable afterClone) {
        CommonSearchService commonSearchService = mock(CommonSearchService.class);
        when(commonSearchService.getOrganizationId("org")).thenReturn("org-id");
        ModuleAttributes attributes = new ModuleAttributes();
        attributes.setSource("source");
        Relationships relationships = new Relationships();
        relationships.setVcs(new VcsData());
        relationships.setSsh(new SshData());
        Module module = new Module();
        module.setId("module-id");
        module.setAttributes(attributes);
        module.setRelationships(relationships);
        Response<List<Module>> modules = new Response<>();
        modules.setData(List.of(module));
        TerrakubeClient terrakubeClient = mock(TerrakubeClient.class);
        when(terrakubeClient.getModuleByNameAndProvider("org-id", "module", "aws")).thenReturn(modules);
        when(terrakubeClient.getAllVersionsByOrganizationIdAndModuleId("org-id", "module-id")).thenAnswer(invocation -> {
            if (apiDown) {
                throw new IllegalStateException("API is down");
            }
            Response<List<ModuleVersion>> versions = new Response<>();
            versions.setData(recorded == null ? List.of() : List.of(version(recorded)));
            return versions;
        });
        GitService gitService = (download, handler) -> {
            if (tag == null) {
                throw new IllegalStateException("no such tag");
            }
            Path zip = Files.writeString(Files.createTempFile(tempDir, "clone", ".zip"), tag);
            afterClone.run();
            handler.accept(zip.toFile());
        };
        return new ModuleServiceImpl(terrakubeClient, storage(backend, gitService), commonSearchService,
                mock(RegistryVcsClient.class), null);
    }

    private static ModuleVersion version(String commit) {
        ModuleVersionAttributes attributes = new ModuleVersionAttributes();
        attributes.setVersion("1.0.0");
        attributes.setGitTag("v1.0.0");
        attributes.setCommit(commit);
        ModuleVersion version = new ModuleVersion();
        version.setAttributes(attributes);
        return version;
    }

    private String stored(Backend backend) throws IOException {
        if (backend == Backend.LOCAL) {
            Path file = tempDir.resolve("home/.terraform-spring-boot/local/modules/org/module/aws/1.0.0/module.zip");
            return Files.exists(file) ? Files.readString(file) : null;
        }
        return archive == null ? null : new String(archive);
    }

    private StorageService storage(Backend backend, GitService gitService) {
        GitService git = gitService != null ? gitService : mock(GitService.class);
        return switch (backend) {
            case S3 -> AwsStorageServiceImpl.builder().s3client(s3()).bucketName("bucket").gitService(git)
                    .registryHostname("host").build();
            case AZURE -> AzureStorageServiceImpl.builder().blobServiceClient(azure()).gitService(git)
                    .registryHostname("host").build();
            case GCS -> GcpStorageServiceImpl.builder().storage(gcs()).bucketName("bucket").gitService(git)
                    .registryHostname("host").build();
            case LOCAL -> LocalStorageServiceImpl.builder().gitService(git).registryHostname("host").build();
        };
    }

    private S3Client s3() {
        S3Client client = mock(S3Client.class);
        when(client.headObject(any(HeadObjectRequest.class))).thenAnswer(invocation -> {
            if (archive == null) {
                throw S3Exception.builder().statusCode(404).build();
            }
            return null;
        });
        when(client.putObject(any(PutObjectRequest.class), any(RequestBody.class))).thenAnswer(invocation -> {
            archive = invocation.<RequestBody>getArgument(1).contentStreamProvider().newStream().readAllBytes();
            return null;
        });
        when(client.deleteObject(DeleteObjectRequest.builder().bucket("bucket")
                .key("registry/org/module/aws/1.0.0/module.zip").build())).thenAnswer(invocation -> archive = null);
        return client;
    }

    private BlobServiceClient azure() {
        BlobServiceClient client = mock(BlobServiceClient.class);
        BlobContainerClient container = mock(BlobContainerClient.class);
        BlobClient blob = mock(BlobClient.class);
        when(client.getBlobContainerClient("registry")).thenReturn(container);
        when(container.exists()).thenReturn(true);
        when(container.getBlobClient("org/module/aws/1.0.0/module.zip")).thenReturn(blob);
        when(blob.exists()).thenAnswer(invocation -> archive != null);
        doAnswer(invocation -> {
            if (archive != null) {
                throw mock(BlobStorageException.class);
            }
            archive = Files.readAllBytes(Path.of(invocation.<String>getArgument(0)));
            return null;
        }).when(blob).uploadFromFile(anyString());
        when(blob.deleteIfExists()).thenAnswer(invocation -> {
            archive = null;
            return true;
        });
        return client;
    }

    private Storage gcs() {
        Storage storage = mock(Storage.class);
        when(storage.get(any(BlobId.class))).thenAnswer(invocation -> archive == null ? null : mock(Blob.class));
        when(storage.create(any(BlobInfo.class), any(byte[].class))).thenAnswer(invocation -> {
            archive = invocation.getArgument(1);
            return null;
        });
        when(storage.delete(BlobId.of("bucket", "registry/org/module/aws/1.0.0/module.zip"))).thenAnswer(invocation -> {
            archive = null;
            return true;
        });
        return storage;
    }
}