/* Linux device mapper on the workflow's private, disposable ext4 volume.
 * Use the kernel ABI directly so invocation and udev waits do not move
 * the edges of the trace. Suspension still waits for in-flight I/O.
 */
#include <errno.h>
#include <linux/dm-ioctl.h>
#include <stdio.h>
#include <string.h>
#include <sys/ioctl.h>
int set_pause(int fd, const char *number, int pause) {
    struct dm_ioctl d = {0};
    if (!*number || strspn(number, "0123456789") != strlen(number))
        return EINVAL;
    if (snprintf(d.name, sizeof d.name, "delay-%s", number) >= (int)sizeof d.name)
        return EINVAL;
    d.version[0] = DM_VERSION_MAJOR;
    d.data_size = d.data_start = sizeof d;
    d.flags = pause ? (DM_SUSPEND_FLAG | DM_SKIP_LOCKFS_FLAG) : 0;
    if (ioctl(fd, DM_DEV_SUSPEND, &d) < 0)
        return errno;
    return 0;
}
